import { existsSync, lstatSync, readFileSync } from 'node:fs'
import { join, sep } from 'node:path'
import { eligible, isValidHostGroup, layout } from '../pool.js'
import { initialWindow, feedback, type Window } from '../provider-window.js'
import { routingFingerprint, securityFingerprint } from '../fingerprints.js'
import {
  createFairState,
  groupPendingByClass,
  groupSingleClass,
  orderPendingByClass,
  orderPendingFair,
  writerSlotLimit,
  type Admission,
  type FairCallerGroup,
  type FairPendingItem,
  type FairState,
} from '../admission.js'
import { estimate } from '../resources.js'
import { DatabaseSync, type StatementSync } from 'node:sqlite'
import { sanitizeText } from '../caller.js'
import { id, check, stable, hash, dir, state } from '../paths.js'
import {
  engineAllowsNetwork,
  engineSessionMiB,
  engineSupportsAccess,
  type AttemptDetails,
  type CallerMeta,
  type Config,
  type Control,
  type Job,
  type NodeSpec,
  type Outcome,
  type PersistedCaller,
  type PsAgentRow,
  type PsCallerGroup,
  type PsHostRow,
  type PsQuery,
  type PsSnapshot,
  type Query,
  type RepoFacts,
  type Submit,
  type WorkspaceLease,
} from '../types.js'
import {
  compile,
  children,
  reviewNode,
  reviewId,
  reviewAnswer,
  parseDecision,
} from '../workflow.js'
import { isCodeReviewRole } from '../gemini-context.js'
import { charge, quotaUsable } from '../accounting.js'
import {
  generation,
  isTransientDbError,
  isTransientFsError,
  probeFileExistsStrict,
  probeRegularFileExistsStrict,
  profileKey,
} from '../profiles.js'
import { quotaKey, accountKey } from '../quota.js'
import type { Endpoint, Repo, Quota } from '../types.js'
import { requireGrant, resolvedRepoSources } from '../project.js'
import { Router, explainIncompatibility } from '../registry.js'
import {
  casMetaFromStat,
  casMetaMatches,
  inferReaderOriginKind,
  inspect,
  inspectAllocReceipt,
  normalizeReaderLease,
  preVerifyExistingCasObject,
  readerViewId,
  recoverAllocatedWorkspace,
  removeAllocReceipt,
  repairCasObjectFromWorkspace,
  resources,
  type CasFileMeta,
  type RecoveredAllocation,
} from '../work.js'
import { safeRestoreQuarantinedWorkspace, type GcReclaimRow } from '../gc-restore.js'
import { clip, fill } from '../tokens.js'

export type SimulatedReservation = {
  endpointKey: string
  accountWindowKey?: string
  sourceWindowKey?: string
  probeGroups?: Set<string>
  fundsDelta?: Map<string, number>
}

export type DomainHostRow = {
  id: string
  state: string
  used: number
  width: number
  created: number
}

export type DomainHostBucket = {
  hosts: DomainHostRow[]
  cursor: number
}

export type SweepDomainHostEntry = {
  runningBusy: DomainHostBucket
  runningIdle: DomainHostBucket
  startingBusy: DomainHostBucket
  gateRef?: Admission
  rejectedAtGateEpoch: Map<string, number>
}

export type SweepDomainHostCache = Map<string, SweepDomainHostEntry>

export type FeasibleReaderHostRow = {
  id: string
  state: string
  used: number
  width: number
  base: number
  extra: number
  workPath: string
  gen: string
  profKey: string
  secFp: string
}

export type FeasibleHostBucket = {
  hosts: FeasibleReaderHostRow[]
  cursor: number
}

export type FeasibleDomainState = {
  busy: FeasibleHostBucket
  idle: FeasibleHostBucket
  gateRef?: Admission
  rejectedAtGate: Map<string, boolean>
}

export type ReaderHostFeasibilityCache = {
  byRepoSource?: Map<string, FeasibleReaderHostRow[]>
  domainState?: Map<string, FeasibleDomainState>
  genByProfile?: Map<string, { ok: true; gen: string } | { ok: false }>
}

export type ReaderPlacementAssessment = {
  feasible: boolean
  accessibleKeys: string[]
  hadTransientError: boolean
}

function buildDomainHostEntry(rows: DomainHostRow[], gate?: Admission): SweepDomainHostEntry {
  const runningBusy: DomainHostRow[] = []
  const runningIdle: DomainHostRow[] = []
  const startingBusy: DomainHostRow[] = []
  for (const r of rows) {
    if (r.used >= r.width) continue
    if (r.state === 'running' && r.used > 0) runningBusy.push(r)
    else if (r.state === 'running') runningIdle.push(r)
    else startingBusy.push(r)
  }
  return {
    runningBusy: { hosts: runningBusy, cursor: 0 },
    runningIdle: { hosts: runningIdle, cursor: 0 },
    startingBusy: { hosts: startingBusy, cursor: 0 },
    gateRef: gate,
    rejectedAtGateEpoch: new Map(),
  }
}

// R31 P2-08: Amortized O(1) attachable-host selection across bucketed cursors + per-gateEpoch
// rejection memoization (eliminates quadratic O(candidates * hosts) scanning under saturation).
function pickAttachableHost(
  domEntry: SweepDomainHostEntry,
  gate: Admission,
  gateEpoch: number,
  e: Endpoint,
  sourceKey: string,
  extra: number,
  adaptive: boolean,
  writer: boolean,
): { host: DomainHostRow; bucket: DomainHostBucket; delta: number; reusingIdle: boolean } | undefined {
  if (domEntry.gateRef !== gate) {
    domEntry.gateRef = gate
    domEntry.runningBusy.cursor = 0
    domEntry.runningIdle.cursor = 0
    domEntry.startingBusy.cursor = 0
    domEntry.rejectedAtGateEpoch.clear()
  }
  const buckets: [DomainHostBucket, boolean][] = [
    [domEntry.runningBusy, false],
    [domEntry.runningIdle, true],
    [domEntry.startingBusy, false],
  ]
  for (const [bucket, reusingIdle] of buckets) {
    if (bucket.cursor >= bucket.hosts.length) continue
    const delta = reusingIdle ? (adaptive ? extra : 0) : extra
    const rejectKey = `${sourceKey}:${Number(writer)}:${Number(reusingIdle)}:${delta}`
    if (domEntry.rejectedAtGateEpoch.get(rejectKey) === gateEpoch) continue
    while (bucket.cursor < bucket.hosts.length) {
      const hc = bucket.hosts[bucket.cursor]
      if (hc.used >= hc.width || !gate.canAttachToHost(hc.id, delta)) {
        bucket.cursor++
        continue
      }
      break
    }
    if (bucket.cursor >= bucket.hosts.length) continue
    if (gate.canRun(e, writer, delta, reusingIdle)) {
      return { host: bucket.hosts[bucket.cursor], bucket, delta, reusingIdle }
    }
    domEntry.rejectedAtGateEpoch.set(rejectKey, gateEpoch)
  }
  return undefined
}

function details(out: AttemptDetails): AttemptDetails {
  const { stopReason, recoveryHint, activity, usageReliable, externalEvidence,
    possiblyExternal, turnCompleted, logFailed, billingUnconfirmed, snapshotMissing } = out
  return { stopReason, recoveryHint, activity, usageReliable, externalEvidence,
    possiblyExternal, turnCompleted, logFailed, billingUnconfirmed, snapshotMissing }
}

// An incomplete watermark is still evidence for this attempt, but cannot anchor the next one.
function usageForResume(out: Outcome) {
  return out.usageReliable === false ? undefined : out.usageCumulative
}

// Apply the same evidence requirements on normal completion and restart recovery.
function settlementOutcome(job: Job, out: Outcome): Outcome {
  const stop = out.stopReason ?? (out.fault === 'host_lost' ? 'host_lost'
    : out.fault === 'auth' ? 'auth_failed' : undefined)
  const interrupted = stop === 'deadline_exceeded' || stop === 'user_cancelled' || stop === 'engine_interrupted'
  const hint = stop === 'auth_failed' ? 'Check the provider credentials before retrying.'
    : interrupted ? 'Inspect the attempt before starting a new run.' : undefined
  if (out.prepareFailed || out.fault === 'environment_changed' || (out.localBackpressure && !out.uncertain))
    return { ...out, stopReason: stop, recoveryHint: out.recoveryHint ?? hint,
      ...(interrupted ? { prepareFailed: true, localBackpressure: false } : {}) }

  const lost = stop === 'host_lost' || out.fault === 'host_lost'
  const missing = out.turnCompleted === false ||
    (interrupted && job.endpoint.engine === 'codex' && !out.turnCompleted)
  const possiblyExternal = !!(out.possiblyExternal || lost || missing || out.logFailed)
  const snapshotMissing = job.workspace.writer && (!out.checkpoint || !!out.checkpointCorrupt)
  const billingUnconfirmed = charge(job.endpoint, out).method === 'unconfirmed'
  const fault = out.fault ?? (interrupted ? 'task' : undefined)
  const integrity = [
    lost && 'host_lost',
    out.logFailed && 'Event log incomplete',
    missing && 'Missing turn completion',
  ].filter((reason): reason is string => !!reason)
  const reasons = [
    ...integrity,
    snapshotMissing && 'Missing writer snapshot',
    billingUnconfirmed && ((stop && stop !== 'completed') || fault || out.uncertain) && 'Unconfirmed billing',
    possiblyExternal && fault && 'Possible external action',
  ].filter(Boolean)
  const uncertain = !!(out.uncertain || reasons.length)
  const externalEvidence = possiblyExternal ? out.externalEvidence ?? integrity[0] : undefined
  const reason = uncertain
    ? [...new Set([...reasons, externalEvidence, out.reason].filter(Boolean))].join(' - ') ||
      'Uncertain execution outcome'
    : out.reason
  const recoveryHint = out.recoveryHint ?? (uncertain ? 'Review the attempt evidence and charges before retrying.'
    : hint)
  return { ...out, stopReason: stop, fault, reason, uncertain, externalEvidence, possiblyExternal,
    snapshotMissing, billingUnconfirmed, recoveryHint }
}

export type Task = AttemptDetails & {
  id: string
  run: string
  node: NodeSpec
  phase: string
  spec: Submit
  createdAt?: number
  pinned?: boolean
  pinIdentity?: string
  epoch: number
  tries: number
  attemptSeq?: number
  rounds?: number
  switches?: number
  firstReserve?: number
  floor: number
  upgrades: number
  work?: WorkspaceLease
  expected?: string
  verifiedDigest?: string
  needsReverify?: boolean
  ref?: string
  prev?: string
  reason?: string
  changes?: string[]
  summary?: string
  session?: string
  resumable?: boolean
  archiveState?: 'pending' | 'ready' | 'failed'
  resumeFrom?: string
  resumeSession?: string
  resumeSource?: string
  resumeUsage?: Record<string, number>
  workspaceReleasedAt?: number
  envRetries?: number
  preClaimRetries?: number
  preClaimNotBefore?: number
  usage?: Record<string, number>
  input?: string
  parent?: string
}
const finished = ['succeeded', 'failed', 'cancelled', 'accepted', 'blocked', 'reconcile']
const good = (t: Task) => ['accepted', 'succeeded'].includes(t.phase)
const active = (t: Task) => ['preparing', 'running', 'cancelling'].includes(t.phase)
const today = () => new Date().toISOString().slice(0, 10)
function nodeWriterDeps(node: NodeSpec, allNodes: NodeSpec[]): NodeSpec[] {
  if (!node.deps.length) return []
  const depSet = new Set(node.deps)
  return allNodes.filter((n) => depSet.has(n.id) && n.access === 'rw')
}
function nodeHasBindableWriter(node: NodeSpec, allNodes: NodeSpec[]): boolean {
  return nodeWriterDeps(node, allNodes).length === 1
}
function nodeRequiresGeminiContext(
  node: NodeSpec,
  allNodes: NodeSpec[],
  isResume: boolean,
): boolean {
  return (
    (isCodeReviewRole(node.role) && !isResume) ||
    Boolean(node.requireContext) ||
    (node.access === 'ro' && nodeWriterDeps(node, allNodes).length >= 1 && !isResume)
  )
}
function nodeHasGeminiContext(node: NodeSpec, allNodes: NodeSpec[], isResume: boolean): boolean {
  const ctx = node.context
  const hasFilesOrGit = Boolean(ctx && ((ctx.files?.length ?? 0) > 0 || Boolean(ctx.gitDiff)))
  const hasValidWriterDiff = Boolean(
    ctx?.includeWriterDiff && nodeHasBindableWriter(node, allNodes) && !isResume,
  )
  return hasFilesOrGit || hasValidWriterDiff
}
function validateNodeGeminiCandidates(
  node: NodeSpec,
  allNodes: NodeSpec[],
  isResume: boolean,
  rawCandidates: string[],
  sources: Config['sources'],
  model?: string,
): string[] {
  const unbindableWriterDiff = Boolean(
    node.context?.includeWriterDiff && (!nodeHasBindableWriter(node, allNodes) || isResume),
  )
  if (unbindableWriterDiff) {
    const nonGemini = rawCandidates.filter((k) => sources[k]?.engine !== 'gemini')
    const pinnedGemini = Boolean(
      model && Object.hasOwn(sources, model) && sources[model]?.engine === 'gemini',
    )
    if (
      (rawCandidates.length > 0 && nonGemini.length === 0) ||
      (pinnedGemini && rawCandidates.length > 0)
    ) {
      throw new Error(
        'GEMINI_CONTEXT_WRITER_REQUIRED: context.includeWriterDiff requires exactly one rw writer dependency',
      )
    }
    return nonGemini
  }
  const needsGeminiContext =
    nodeRequiresGeminiContext(node, allNodes, isResume) &&
    !nodeHasGeminiContext(node, allNodes, isResume)
  if (needsGeminiContext) {
    const nonGemini = rawCandidates.filter((k) => sources[k]?.engine !== 'gemini')
    if (rawCandidates.length > 0 && nonGemini.length === 0) {
      throw new Error(
        `GEMINI_CONTEXT_REQUIRED: role "${node.role}" on node "${node.id}" cannot route to Gemini without context.files, context.gitDiff, or context.includeWriterDiff`,
      )
    }
    return nonGemini
  }
  return rawCandidates
}
export class CasStatMutatedError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'CasStatMutatedError'
  }
}
class Busy extends Error {}
// P1-03, B4 & R41 P2-13: Backfill missing `originKind` on legacy Schema v14 Reader workspaces
// using pre-probed kinds collected OUTSIDE `BEGIN IMMEDIATE` (falling back to pure path-prefix
// inference without ever invoking synchronous Git subprocesses under the SQLite write lock!).
function normalizeLegacyReaderWorkspace(
  w: any,
  repoPath?: string,
  preResolvedKinds?: Map<string, 'repo' | 'git' | 'copy'>,
): boolean {
  if (!w || typeof w !== 'object' || w.kind !== 'reader' || w.originKind) return false
  if (typeof w.path !== 'string' || !w.path) return false
  const preKey = (repoPath ?? '') + '\0' + w.path
  const pre = preResolvedKinds?.get(preKey)
  if (pre) {
    w.originKind = pre
  } else if (repoPath && w.path === repoPath) {
    w.originKind = 'repo'
  } else if (w.path.startsWith(join(state, 'copies') + sep)) {
    w.originKind = 'copy'
  } else if (w.path.startsWith(join(state, 'worktrees') + sep)) {
    w.originKind = 'git'
  } else {
    w.originKind = 'repo'
  }
  return true
}
export class Store {
  readonly path: string
  db: DatabaseSync
  private statements = new Map<string, StatementSync>()
  private _txDepth = 0
  private _pendingRoVersion = 0
  private _pendingRwVersion = 0
  private _lastSeenDataVersion = -1
  private _syncedDbRoVer = -1
  private _syncedDbRwVer = -1
  private _hasPendingWorkCache?: { roVer: number; rwVer: number; hasPending: boolean }
  private _lastAdmitHadTransientError = false
  private _lastAdmitTransientClasses: { ro: boolean; rw: boolean } = { ro: false, rw: false }
  private _lastAdmitFastPatched: {
    ro?: string
    rw?: string
    roFrom?: string
    rwFrom?: string
    roRemoved?: string[]
    rwRemoved?: string[]
  } = {}
  private _pendingClassCache: {
    ro?: { version: number; dbVersion: number; itemsById: Map<string, FairPendingItem> }
    rw?: { version: number; dbVersion: number; itemsById: Map<string, FairPendingItem> }
  } = {}
  private _pendingDelta: {
    ro?: {
      fromVer: number
      toVer: number
      dbVer: number
      added: FairPendingItem[]
      removed: string[]
    }
    rw?: {
      fromVer: number
      toVer: number
      dbVer: number
      added: FairPendingItem[]
      removed: string[]
    }
  } = {}
  private statement(sql: string) {
    let q = this.statements.get(sql)
    if (!q) {
      q = this.db.prepare(sql)
      this.statements.set(sql, q)
    }
    return q
  }
  constructor(path: string) {
    this.path = path
    this.db = new DatabaseSync(path)
    // Deterministic JS Unicode substring matchers for exact single-query `ps` filtering
    // (handles full Unicode case folding like U+212A and non-ASCII directories without N+1 scans).
    this.db.function('omen_has', { deterministic: true }, (text: unknown, needle: unknown) =>
      typeof text === 'string' && typeof needle === 'string' && text.toLowerCase().includes(needle)
        ? 1
        : 0,
    )
    this.db.function(
      'omen_path_or_fallback',
      { deterministic: true },
      (effPath: unknown, fallbackMatched: unknown, needle: unknown) => {
        if (typeof effPath === 'string' && effPath.length > 0) {
          return typeof needle === 'string' && effPath.toLowerCase().includes(needle) ? 1 : 0
        }
        return fallbackMatched ? 1 : 0
      },
    )
    const schema = this.row('PRAGMA user_version').user_version
    check(
      [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17].includes(schema),
      'Unsupported Omen database version',
    )
    // Keep WAL + synchronous=FULL so committed admission/terminal transactions stay power-loss durable.
    this.db.exec(
      'PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;PRAGMA busy_timeout=3000;PRAGMA foreign_keys=ON',
    )
    this.db.exec(
      [
        'CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,epoch INTEGER,created INTEGER,paused INTEGER DEFAULT 0,access TEXT)',
        'CREATE INDEX IF NOT EXISTS runs_by_created ON runs(created DESC, id DESC)',
        'CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,run TEXT REFERENCES runs(id),name TEXT,phase TEXT,data TEXT,UNIQUE(run,name))',
        'CREATE INDEX IF NOT EXISTS queue ON tasks(phase,run)',
        "CREATE INDEX IF NOT EXISTS tasks_active_by_run ON tasks(run) WHERE phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile')",
        'CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY,run TEXT,task TEXT,kind TEXT,detail TEXT,at INTEGER)',
        'CREATE INDEX IF NOT EXISTS by_run ON events(run,seq)',
        "CREATE INDEX IF NOT EXISTS sched_pending ON tasks(run) WHERE phase IN ('queued','waiting')",
        "CREATE INDEX IF NOT EXISTS sched_pending_access ON tasks((CASE WHEN json_extract(data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)) WHERE phase IN ('queued','waiting')",
        "CREATE INDEX IF NOT EXISTS sched_pending_run_access ON tasks(run, (CASE WHEN json_extract(data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)) WHERE phase IN ('queued','waiting')",
        "CREATE INDEX IF NOT EXISTS tasks_pending_archive_ref ON tasks(json_extract(data, '$.ref')) WHERE json_valid(data) = 1 AND json_extract(data, '$.archiveState') = 'pending'",
        'CREATE TABLE IF NOT EXISTS pending_versions(cls TEXT PRIMARY KEY,ver INTEGER NOT NULL DEFAULT 0)',
        "INSERT OR IGNORE INTO pending_versions VALUES('ro',0),('rw',0)",
        'CREATE TABLE IF NOT EXISTS task_deps(run TEXT NOT NULL,dep TEXT NOT NULL,task_id TEXT NOT NULL,access TEXT NOT NULL,PRIMARY KEY(run,dep,task_id))',
        'CREATE INDEX IF NOT EXISTS task_deps_lookup ON task_deps(run,dep,access)',
        'CREATE INDEX IF NOT EXISTS task_deps_by_task ON task_deps(task_id)',
        'CREATE TABLE IF NOT EXISTS task_dep_counts(task_id TEXT PRIMARY KEY,unfinished INTEGER NOT NULL DEFAULT 0,not_good INTEGER NOT NULL DEFAULT 0)',
        'CREATE TABLE IF NOT EXISTS outbox_legacy_windows(bucket TEXT NOT NULL,attempt_id TEXT NOT NULL,PRIMARY KEY(bucket,attempt_id))',
        'CREATE INDEX IF NOT EXISTS outbox_legacy_windows_by_attempt ON outbox_legacy_windows(attempt_id)',
        "CREATE INDEX IF NOT EXISTS events_timing_by_task ON events(task,kind,at) WHERE kind IN ('preparing','running','succeeded','accepted','failed','cancelled','blocked','reconcile')",
        "CREATE INDEX IF NOT EXISTS events_applied_by_task ON events(task) WHERE kind='applied'",
        'CREATE TABLE IF NOT EXISTS requests(k TEXT PRIMARY KEY,digest TEXT,response TEXT,status TEXT NOT NULL DEFAULT \'completed\')',
        'CREATE TABLE IF NOT EXISTS attempts(id TEXT PRIMARY KEY,task TEXT,n INTEGER,endpoint TEXT,epoch INTEGER,closed INTEGER DEFAULT 0,outcome TEXT,UNIQUE(task,n))',
        'CREATE UNIQUE INDEX IF NOT EXISTS one_live ON attempts(task) WHERE closed=0',
        'CREATE TABLE IF NOT EXISTS dispatch_outbox(attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),job TEXT,state TEXT,created INTEGER)',
        'CREATE TABLE IF NOT EXISTS hosts(id TEXT PRIMARY KEY,domain TEXT,state TEXT,width INTEGER,base INTEGER,extra INTEGER,writer INTEGER,created INTEGER,cursor INTEGER DEFAULT 0,group_id TEXT,used_lanes INTEGER NOT NULL DEFAULT 0)',
        "CREATE INDEX IF NOT EXISTS live_hosts ON hosts(domain,state) WHERE state!='dead'",
        'CREATE TABLE IF NOT EXISTS host_attempts(attempt TEXT PRIMARY KEY REFERENCES attempts(id),host TEXT REFERENCES hosts(id),closed INTEGER DEFAULT 0,seq INTEGER DEFAULT 0,session TEXT,turn TEXT)',
        'CREATE INDEX IF NOT EXISTS open_lanes ON host_attempts(host,closed)',
        'CREATE INDEX IF NOT EXISTS host_attempts_open_host ON host_attempts(host) WHERE closed=0',
        'CREATE TABLE IF NOT EXISTS host_open_lanes(host TEXT PRIMARY KEY,used INTEGER NOT NULL DEFAULT 0 CHECK(used>=0))',
        'CREATE TRIGGER IF NOT EXISTS release_lane AFTER UPDATE OF closed ON attempts WHEN NEW.closed=1 BEGIN UPDATE host_attempts SET closed=1 WHERE attempt=NEW.id; END',
        'CREATE TABLE IF NOT EXISTS leases(k TEXT PRIMARY KEY,holder TEXT,bucket TEXT)',
        'CREATE INDEX IF NOT EXISTS leases_by_holder ON leases(holder)',
        'CREATE TABLE IF NOT EXISTS slot_counts(bucket TEXT PRIMARY KEY,used INTEGER NOT NULL CHECK(used>=0))',
        'CREATE TABLE IF NOT EXISTS run_specs(run TEXT PRIMARY KEY REFERENCES runs(id),spec TEXT NOT NULL)',
        'CREATE TABLE IF NOT EXISTS run_callers(run TEXT PRIMARY KEY REFERENCES runs(id),req_key TEXT,repo_path TEXT,session TEXT,via TEXT,client TEXT,client_version TEXT,caller_cwd TEXT,caller_pid INTEGER,caller_ppid INTEGER,conversation_id TEXT,pane_id TEXT,remote INTEGER DEFAULT 0,created INTEGER)',
        'CREATE INDEX IF NOT EXISTS run_callers_by_session ON run_callers(session)',
        'CREATE TABLE IF NOT EXISTS provider_windows(k TEXT PRIMARY KEY,width INTEGER,successes INTEGER,until_ms INTEGER,epoch INTEGER,probing INTEGER)',
        'CREATE TABLE IF NOT EXISTS provider_window_bursts(k TEXT PRIMARY KEY,epoch INTEGER NOT NULL,min_width INTEGER NOT NULL,ceiling INTEGER,hold_upgrade INTEGER DEFAULT 0,absent_legacy INTEGER DEFAULT 0)',
        'CREATE TABLE IF NOT EXISTS provider_window_dirty(k TEXT PRIMARY KEY)',
        'CREATE TABLE IF NOT EXISTS outbox_dirty_attempts(attempt_id TEXT PRIMARY KEY)',
        'CREATE TABLE IF NOT EXISTS funds(k TEXT PRIMARY KEY,spent INTEGER DEFAULT 0,held INTEGER DEFAULT 0,provisional INTEGER NOT NULL DEFAULT 0,CHECK(held>=0 AND spent>=0 AND provisional>=0))',
        'CREATE TABLE IF NOT EXISTS reserved(attempt TEXT,k TEXT,amount INTEGER,PRIMARY KEY(attempt,k))',
        'CREATE TABLE IF NOT EXISTS auth_exclusions(task TEXT, account TEXT, generation TEXT, PRIMARY KEY(task,account))',
        'CREATE TABLE IF NOT EXISTS auth_versions(account TEXT PRIMARY KEY, generation TEXT, epoch INTEGER DEFAULT 0)',
        'CREATE TABLE IF NOT EXISTS health(k TEXT PRIMARY KEY,until_ms INTEGER,fault TEXT)',
        'CREATE TABLE IF NOT EXISTS evidence(k TEXT PRIMARY KEY,ref TEXT,at INTEGER)',
        'CREATE INDEX IF NOT EXISTS by_source ON attempts(endpoint,closed)',
        'CREATE TABLE IF NOT EXISTS quotas(k TEXT PRIMARY KEY,data TEXT NOT NULL)',
        'CREATE TABLE IF NOT EXISTS charges(attempt TEXT PRIMARY KEY,source TEXT,method TEXT,amount INTEGER,reserve INTEGER,usage TEXT,at INTEGER)',
        "CREATE INDEX IF NOT EXISTS charges_unsettled ON charges(attempt) WHERE method!='receipt' AND (method='unconfirmed' OR amount>reserve)",
        'CREATE TABLE IF NOT EXISTS receipts(attempt TEXT PRIMARY KEY,amount INTEGER,prior INTEGER,at INTEGER)',
        'CREATE TABLE IF NOT EXISTS actions(attempt TEXT PRIMARY KEY,state TEXT,detail TEXT,at INTEGER)',
        "CREATE INDEX IF NOT EXISTS pending_jobs ON dispatch_outbox(state) WHERE state!='closed'",
        'CREATE TABLE IF NOT EXISTS source_latency(k TEXT PRIMARY KEY,ewma_ms REAL NOT NULL,samples INTEGER NOT NULL,updated_at INTEGER NOT NULL)',
        'CREATE TABLE IF NOT EXISTS integrations(id TEXT PRIMARY KEY,run TEXT NOT NULL REFERENCES runs(id),epoch INTEGER NOT NULL,req_key TEXT UNIQUE,req_digest TEXT,state TEXT NOT NULL,repo_key TEXT,repo_path TEXT,repo_common TEXT,branch TEXT,commit_oid TEXT,internal_commit_oid TEXT,internal_expected_old_oid TEXT,baseline_oid TEXT,expected_old_oid TEXT,candidate_tree TEXT,initial_head_ref TEXT,initial_head_oid TEXT,initial_index_tree TEXT,merge_requested INTEGER DEFAULT 0,merge_state TEXT,verify_ref TEXT,worktree TEXT,cleanup_state TEXT DEFAULT \'none\',ref_owned INTEGER DEFAULT 0,result TEXT,created INTEGER NOT NULL,updated INTEGER NOT NULL)',
        "CREATE UNIQUE INDEX IF NOT EXISTS one_live_integration ON integrations(run) WHERE state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
        'CREATE TABLE IF NOT EXISTS integration_artifacts(id TEXT PRIMARY KEY,run TEXT NOT NULL,integration_id TEXT NOT NULL,command TEXT,commit_oid TEXT,created INTEGER NOT NULL)',
        'CREATE INDEX IF NOT EXISTS integration_artifacts_by_run ON integration_artifacts(run)',
        'CREATE TABLE IF NOT EXISTS integrate_worktrees(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,run TEXT NOT NULL,repo_path TEXT NOT NULL,repo_common TEXT NOT NULL,expected_commit TEXT NOT NULL,worktree_identity TEXT,state TEXT NOT NULL DEFAULT \'active\',created INTEGER NOT NULL,updated INTEGER NOT NULL)',
        'CREATE TABLE IF NOT EXISTS integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT \'active\',created INTEGER NOT NULL,updated INTEGER NOT NULL,claim_path TEXT)',
        'CREATE INDEX IF NOT EXISTS integration_resources_by_int ON integration_resources(integration_id,cleanup_state)',
        'CREATE TABLE IF NOT EXISTS ref_ownership(repo_common TEXT NOT NULL,ref_name TEXT NOT NULL,run TEXT NOT NULL,repo_key TEXT NOT NULL,repo_path TEXT NOT NULL,owned_oid TEXT NOT NULL,publication_id TEXT NOT NULL,state TEXT NOT NULL,updated INTEGER NOT NULL,PRIMARY KEY(repo_common,ref_name))',
        'CREATE INDEX IF NOT EXISTS ref_ownership_by_run ON ref_ownership(run,state)',
        'CREATE TABLE IF NOT EXISTS gc_batches(id TEXT PRIMARY KEY,run TEXT NOT NULL,run_epoch INTEGER NOT NULL,terminal_seq INTEGER NOT NULL,expected_tasks TEXT NOT NULL,state TEXT NOT NULL,created INTEGER NOT NULL,updated INTEGER NOT NULL)',
        'CREATE INDEX IF NOT EXISTS gc_batches_by_run ON gc_batches(run,state)',
        'CREATE TABLE IF NOT EXISTS gc_reclaims(id TEXT PRIMARY KEY,batch_id TEXT,task TEXT NOT NULL,run TEXT NOT NULL,kind TEXT NOT NULL,repo_path TEXT,repo_common TEXT,branch TEXT,branch_base TEXT,branch_state TEXT NOT NULL DEFAULT \'none\',orig_path TEXT NOT NULL,quarantine_path TEXT NOT NULL,work_identity TEXT NOT NULL,expected_digest TEXT,expected_inventory TEXT,quarantine_digest TEXT,quarantine_inventory TEXT,quarantined_at INTEGER,state TEXT NOT NULL,detail TEXT,created INTEGER NOT NULL,updated INTEGER NOT NULL)',
        "CREATE INDEX IF NOT EXISTS gc_reclaims_active ON gc_reclaims(state) WHERE state IN ('planned','quarantined','verified','deleting','deleted','restore_conflict','reconcile')",
        "CREATE TABLE IF NOT EXISTS cas_objects(digest TEXT PRIMARY KEY,state TEXT NOT NULL DEFAULT 'live',created INTEGER NOT NULL,updated INTEGER NOT NULL,pending_since INTEGER,verified_identity TEXT,verified_size INTEGER,verified_mtime_ns TEXT,verified_ctime_ns TEXT)",
        'CREATE TABLE IF NOT EXISTS cas_refs(attempt TEXT NOT NULL,digest TEXT NOT NULL,created INTEGER NOT NULL,PRIMARY KEY(attempt,digest))',
        'CREATE INDEX IF NOT EXISTS cas_refs_by_digest ON cas_refs(digest)',
        "CREATE TABLE IF NOT EXISTS cas_pending(path TEXT PRIMARY KEY,attempt TEXT,file_identity TEXT,state TEXT NOT NULL DEFAULT 'planned',created INTEGER NOT NULL,updated INTEGER NOT NULL,claim_path TEXT)",
        "CREATE INDEX IF NOT EXISTS cas_pending_active ON cas_pending(state) WHERE state IN ('planned','active')",
      ].join(';'),
    )
    const receiptsToRemove: string[] = []
    // R40 P2-11 & R41 P2-13: Perform Copy manifest validation, Git worktree recovery, and pre-v15
    // legacy reader Git probing OUTSIDE SQLite's `BEGIN IMMEDIATE` write lock so expensive FS/Git
    // operations NEVER stall concurrent database writers during startup!
    const preRecoveredPreparing = this.probeOpenPreparingAllocationsOutsideTx()
    const preSchema = Number(this.row('PRAGMA user_version')?.user_version ?? 0)
    const preLegacyReaderKinds =
      preSchema > 0 && preSchema < 15 ? this.probeLegacyV14ReaderKindsOutsideTx() : undefined
    this.tx(() => {
      // Run ALL additive idempotent column migrations and the `release_slot` trigger BEFORE any
      // schema-version data repairs (`schema < 17`, `repairOpenUnstartedAttemptsInTx`) so repair
      // helpers like `closeAndRefundUnstartedAttemptInTx` -> `releaseWindowBurstOnAttemptClose`
      // ALWAYS see the full v17 schema and live `slot_counts` trigger on upgraded DBs!
      const casPendingCols = new Set(
        this.rows('PRAGMA table_info(cas_pending)').map((r: any) => String(r.name)),
      )
      if (!casPendingCols.has('claim_path')) {
        this.db.exec('ALTER TABLE cas_pending ADD COLUMN claim_path TEXT')
      }
      const rcCols = new Set(
        this.rows('PRAGMA table_info(run_callers)').map((r: any) => String(r.name)),
      )
      if (!rcCols.has('repo_path')) this.db.exec('ALTER TABLE run_callers ADD COLUMN repo_path TEXT')
      const pwbCols = new Set(
        this.rows('PRAGMA table_info(provider_window_bursts)').map((r: any) => String(r.name)),
      )
      if (!pwbCols.has('ceiling'))
        this.db.exec('ALTER TABLE provider_window_bursts ADD COLUMN ceiling INTEGER')
      if (!pwbCols.has('hold_upgrade'))
        this.db.exec(
          'ALTER TABLE provider_window_bursts ADD COLUMN hold_upgrade INTEGER DEFAULT 0',
        )
      if (!pwbCols.has('absent_legacy'))
        this.db.exec(
          'ALTER TABLE provider_window_bursts ADD COLUMN absent_legacy INTEGER DEFAULT 0',
        )
      const hostCols = new Set(
        this.rows('PRAGMA table_info(hosts)').map((r: any) => String(r.name)),
      )
      if (!hostCols.has('used_lanes')) {
        this.db.exec('ALTER TABLE hosts ADD COLUMN used_lanes INTEGER NOT NULL DEFAULT 0')
      }
      const fundsCols = new Set(
        this.rows('PRAGMA table_info(funds)').map((r: any) => String(r.name)),
      )
      if (!fundsCols.has('provisional')) {
        this.db.exec('ALTER TABLE funds ADD COLUMN provisional INTEGER NOT NULL DEFAULT 0')
        this.db.exec(`
          UPDATE funds SET provisional = coalesce((
            SELECT sum(c.amount)
            FROM charges c
            JOIN reserved r ON r.attempt = c.attempt AND r.k = funds.k
            WHERE c.method != 'receipt' AND (c.method = 'unconfirmed' OR c.amount > c.reserve)
          ), 0)
          WHERE k LIKE 'usd:%'
        `)
      }
      // R29 P2-02: Create `reader_view_refs` + triggers + one-time backfill atomically inside the
      // same transaction gated by durable `schema_markers`, propagating DB insertion errors!
      this.db.exec(`
        CREATE TABLE IF NOT EXISTS schema_markers(k TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS reader_view_refs(view_id TEXT NOT NULL,ref_key TEXT NOT NULL,PRIMARY KEY(view_id,ref_key));
        CREATE INDEX IF NOT EXISTS reader_view_refs_by_ref ON reader_view_refs(ref_key);
        CREATE TRIGGER IF NOT EXISTS rv_refs_outbox_close AFTER UPDATE OF state ON dispatch_outbox
        WHEN NEW.state='closed'
        BEGIN
          DELETE FROM reader_view_refs WHERE ref_key='outbox:' || NEW.attempt_id;
        END;
        CREATE TRIGGER IF NOT EXISTS rv_refs_outbox_del AFTER DELETE ON dispatch_outbox
        BEGIN
          DELETE FROM reader_view_refs WHERE ref_key='outbox:' || OLD.attempt_id;
        END;
        CREATE TRIGGER IF NOT EXISTS rv_refs_task_release AFTER UPDATE OF data ON tasks
        WHEN json_extract(NEW.data,'$.workspaceReleasedAt') IS NOT NULL
          OR json_extract(NEW.data,'$.expected') IS NULL
        BEGIN
          DELETE FROM reader_view_refs WHERE ref_key='writer:' || NEW.id;
        END;
        CREATE TRIGGER IF NOT EXISTS rv_refs_task_del AFTER DELETE ON tasks
        BEGIN
          DELETE FROM reader_view_refs WHERE ref_key='writer:' || OLD.id;
        END;
      `)
      if (!this.row("SELECT 1 FROM schema_markers WHERE k='reader_view_refs_v1'")) {
        for (const row of this.rows(
          "SELECT attempt_id, job FROM dispatch_outbox WHERE state!='closed'",
        ) as { attempt_id: string; job: string }[]) {
          let j: any
          try {
            j = JSON.parse(row.job)
          } catch {
            continue
          }
          const vid =
            typeof j?.readerView?.viewId === 'string'
              ? j.readerView.viewId
              : j?.expectedWriter?.workspace && typeof j?.expectedWriter?.digest === 'string'
                ? readerViewId(j.expectedWriter)
                : undefined
          if (vid) {
            this.exec(
              'INSERT OR IGNORE INTO reader_view_refs(view_id, ref_key) VALUES(?,?)',
              vid,
              'outbox:' + row.attempt_id,
            )
          }
        }
        for (const row of this.rows(
          "SELECT id, data FROM tasks WHERE json_extract(data,'$.work.writer')=1 AND json_extract(data,'$.expected') IS NOT NULL AND json_extract(data,'$.workspaceReleasedAt') IS NULL",
        ) as { id: string; data: string }[]) {
          let parsed: any
          try {
            parsed = JSON.parse(row.data)
          } catch {
            continue
          }
          if (
            parsed?.work?.writer &&
            parsed.work.kind !== 'preparing' &&
            typeof parsed.expected === 'string'
          ) {
            const vid = readerViewId({ workspace: parsed.work, digest: parsed.expected })
            this.exec(
              'INSERT OR IGNORE INTO reader_view_refs(view_id, ref_key) VALUES(?,?)',
              vid,
              'writer:' + row.id,
            )
          }
        }
        this.exec("INSERT INTO schema_markers(k) VALUES('reader_view_refs_v1')")
      }
      if (schema === 1) {
        this.db.exec(`ALTER TABLE leases ADD COLUMN bucket TEXT;
          INSERT OR IGNORE INTO run_specs SELECT run,json_remove(json_extract(data,'$.spec'),'$.nodes') FROM tasks;
          UPDATE tasks SET data=json_remove(data,'$.spec')`)
        for (const { k } of this.rows(
          "SELECT k FROM leases WHERE k GLOB 'slot:*' OR k GLOB 'endpoint:*' OR k GLOB 'session:*' OR k GLOB 'probe:*'",
        ))
          this.exec('UPDATE leases SET bucket=? WHERE k=?', k.slice(0, k.lastIndexOf(':') + 1), k)
      }
      this.db.exec(`CREATE TRIGGER IF NOT EXISTS release_slot AFTER DELETE ON leases WHEN OLD.bucket IS NOT NULL
        BEGIN UPDATE slot_counts SET used=used-1 WHERE bucket=OLD.bucket; END`)
      if (schema > 0 && schema < 13) {
        const reqCols = new Set(
          this.rows('PRAGMA table_info(requests)').map((r: any) => String(r.name)),
        )
        if (!reqCols.has('status'))
          this.db.exec("ALTER TABLE requests ADD COLUMN status TEXT NOT NULL DEFAULT 'completed'")
        const cols = new Set(
          this.rows('PRAGMA table_info(integrations)').map((r: any) => String(r.name)),
        )
        for (const [col, def] of [
          ['repo_key', 'TEXT'],
          ['repo_path', 'TEXT'],
          ['repo_common', 'TEXT'],
          ['internal_commit_oid', 'TEXT'],
          ['internal_expected_old_oid', 'TEXT'],
          ['expected_old_oid', 'TEXT'],
          ['candidate_tree', 'TEXT'],
          ['initial_head_ref', 'TEXT'],
          ['initial_head_oid', 'TEXT'],
          ['initial_index_tree', 'TEXT'],
          ['merge_requested', 'INTEGER DEFAULT 0'],
          ['merge_state', 'TEXT'],
          ['cleanup_state', "TEXT DEFAULT 'none'"],
          ['ref_owned', 'INTEGER DEFAULT 0'],
        ] as const) {
          if (!cols.has(col)) this.db.exec(`ALTER TABLE integrations ADD COLUMN ${col} ${def}`)
        }
        const gcCols = new Set(
          this.rows('PRAGMA table_info(gc_reclaims)').map((r: any) => String(r.name)),
        )
        for (const [col, def] of [
          ['batch_id', 'TEXT'],
          ['branch', 'TEXT'],
          ['branch_base', 'TEXT'],
          ['branch_state', "TEXT NOT NULL DEFAULT 'none'"],
          ['quarantine_digest', 'TEXT'],
          ['quarantine_inventory', 'TEXT'],
          ['quarantined_at', 'INTEGER'],
          ['detail', 'TEXT'],
        ] as const) {
          if (!gcCols.has(col)) this.db.exec(`ALTER TABLE gc_reclaims ADD COLUMN ${col} ${def}`)
        }
        // P2-01: Backfill missing branch metadata on legacy v9 `gc_reclaims` rows from task.work!
        const legacyRows = this.rows(
          "SELECT id, task FROM gc_reclaims WHERE kind='git' AND branch IS NULL AND state IN ('planned','quarantined','verified','deleting','deleted')",
        ) as { id: string; task: string }[]
        for (const lr of legacyRows) {
          const tRow = this.row('SELECT data FROM tasks WHERE id=?', lr.task)
          if (!tRow) continue
          let tData: any
          try {
            tData = JSON.parse(tRow.data)
          } catch {
            continue
          }
          const w = tData?.work
          if (
            w?.kind === 'git' &&
            typeof w.branch === 'string' &&
            w.branch.startsWith('omen/') &&
            !w.branch.startsWith('omen/run-') &&
            typeof w.base === 'string'
          ) {
            this.exec(
              "UPDATE gc_reclaims SET branch=?,branch_base=?,branch_state='pending' WHERE id=?",
              w.branch,
              w.base,
              lr.id,
            )
          }
        }
        this.db.exec(
          "DROP INDEX IF EXISTS one_live_integration; CREATE UNIQUE INDEX IF NOT EXISTS one_live_integration ON integrations(run) WHERE state IN ('preparing','verifying','ready_to_publish','publishing','reconcile'); DROP INDEX IF EXISTS gc_reclaims_active; CREATE INDEX IF NOT EXISTS gc_reclaims_active ON gc_reclaims(state) WHERE state IN ('planned','quarantined','verified','deleting','deleted','restore_conflict','reconcile')",
        )
      }
      if (schema > 0 && schema < 15) {
        const casCols = new Set(
          this.rows('PRAGMA table_info(cas_objects)').map((r: any) => String(r.name)),
        )
        for (const [col, def] of [
          ['verified_identity', 'TEXT'],
          ['verified_size', 'INTEGER'],
          ['verified_mtime_ns', 'TEXT'],
          ['verified_ctime_ns', 'TEXT'],
        ] as const) {
          if (!casCols.has(col)) this.db.exec(`ALTER TABLE cas_objects ADD COLUMN ${col} ${def}`)
        }
        // P1-03, B4 & R41 P2-13: Backfill `originKind` on historical v14 Reader workspaces using
        // pre-probed kinds resolved outside `BEGIN IMMEDIATE` (zero Git subprocesses under lock!).
        for (const tr of this.rows('SELECT id, data FROM tasks')) {
          let td: any
          try {
            td = JSON.parse(tr.data)
          } catch {
            continue
          }
          if (normalizeLegacyReaderWorkspace(td?.work, undefined, preLegacyReaderKinds)) {
            this.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), tr.id)
          }
        }
        for (const orow of this.rows('SELECT attempt_id, job FROM dispatch_outbox WHERE job IS NOT NULL')) {
          let jb: any
          try {
            jb = JSON.parse(orow.job)
          } catch {
            continue
          }
          if (normalizeLegacyReaderWorkspace(jb?.workspace, jb?.repo?.path, preLegacyReaderKinds)) {
            this.exec(
              'UPDATE dispatch_outbox SET job=? WHERE attempt_id=?',
              JSON.stringify(jb),
              orow.attempt_id,
            )
          }
        }
      }
      if (schema > 0 && schema < 16) {
        const resCols = new Set(
          this.rows('PRAGMA table_info(integration_resources)').map((r: any) => String(r.name)),
        )
        if (!resCols.has('claim_path')) {
          this.db.exec('ALTER TABLE integration_resources ADD COLUMN claim_path TEXT')
        }
        // P1-05: Mark historical unapplied Schema <16 succeeded Copy Writers (missing `verifiedDigest`)
        // as requiring verify-only reverification — preserving copy & checkpoint, NEVER faking `verifiedDigest = expected`!
        for (const tr of this.rows("SELECT id, data FROM tasks WHERE phase='succeeded'")) {
          let td: any
          try {
            td = JSON.parse(tr.data)
          } catch {
            continue
          }
          if (
            td?.work?.kind === 'copy' &&
            td.work.writer &&
            typeof td.expected === 'string' &&
            !td.verifiedDigest &&
            !this.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", tr.id)
          ) {
            td.needsReverify = true
            td.phase = 'blocked'
            td.reason =
              'REVERIFY_REQUIRED: upgraded from Schema <16; run reverify before apply'
            this.exec(
              "UPDATE tasks SET phase='blocked', data=? WHERE id=?",
              JSON.stringify(td),
              tr.id,
            )
            this.exec(
              "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'blocked',?,?)",
              td.run,
              tr.id,
              td.reason,
              Date.now(),
            )
          }
        }
      }
      if (schema > 0 && schema < 17) {
        // Round 19 P1-01 & P1-02: Repair historical pre-v17 resume records transactionally!
        // 1. Block incompatible historical non-single / write resume tasks (e.g., queued `plan` runs
        //    with `spec.resume`) so delegated children can never inherit a coordinator session.
        // 2. Backfill missing immutable `resumeFrom`/`resumeSession`/`resumeSource`/`resumeUsage`
        //    snapshots from earliest `dispatch_outbox.job` (or unambiguous unrevised single-attempt
        //    prior), blocking ambiguous non-terminal legacy resumes instead of guessing.
        for (const tr of this.rows('SELECT id, run, phase, data FROM tasks')) {
          let td: any
          try {
            td = JSON.parse(tr.data)
          } catch {
            continue
          }
          const specRow = this.row('SELECT spec FROM run_specs WHERE run=?', tr.run)
          if (!specRow) continue
          let spec: any
          try {
            spec = JSON.parse(specRow.spec)
          } catch {
            continue
          }
          if (!spec?.resume) continue
          td.spec = spec
          const taskObj = td as Task
          const openAttempts = this.rows(
            'SELECT a.id, o.state AS outbox_state, o.job FROM attempts a LEFT JOIN dispatch_outbox o ON o.attempt_id=a.id WHERE a.task=? AND a.closed=0',
            tr.id,
          ) as { id: string; outbox_state: string | null; job: string | null }[]
          let allProvenUnstarted = false
          if (openAttempts.length > 0) {
            try {
              allProvenUnstarted = openAttempts.every((oa) =>
                this.isAttemptProvenUnstarted(oa.id, oa.outbox_state, oa.job),
              )
            } catch {
              // R38 P1-07: Transient probe failure MUST NOT prove non-launch!
              allProvenUnstarted = false
            }
          }
          const isCompatible = this.isResumeEligibleTask(taskObj)
          if (!isCompatible) {
            const reason = 'RESUME_INCOMPATIBLE: resume requires single read-only workflow'
            if (openAttempts.length > 0) {
              if (allProvenUnstarted) {
                // R38 P1-03 & R40 P2-11: Apply pre-probed ownership recovery BEFORE closing any
                // preparing attempt during pre-v17 migration (deferring on transient/unverifiable!).
                const ownershipOk = this.recoverPreparingAttemptsForTaskInTx(
                  taskObj,
                  openAttempts,
                  receiptsToRemove,
                  preRecoveredPreparing,
                )
                if (ownershipOk) {
                  this.blockUnstartedAttemptsInTx(
                    taskObj,
                    openAttempts.map((oa) => oa.id),
                    reason,
                  )
                }
              }
              // Uncertain / already-dispatched open attempts remain active for scheduler stop/reconcile!
            } else if (['queued', 'waiting', 'failed'].includes(taskObj.phase)) {
              taskObj.phase = 'blocked'
              taskObj.reason = reason
              delete taskObj.needsReverify
              this.exec(
                "UPDATE tasks SET phase='blocked', data=? WHERE id=?",
                JSON.stringify({ ...taskObj, spec: undefined }),
                tr.id,
              )
              this.exec(
                "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'blocked',?,?)",
                tr.run,
                tr.id,
                reason,
                Date.now(),
              )
              this.exec('DELETE FROM leases WHERE holder=?', tr.id)
            }
            continue
          }
          if (!taskObj.resumeFrom || !taskObj.resumeSession || !taskObj.resumeSource) {
            const resolved = this.resolveLegacyResumeSnapshotInTx(taskObj)
            if (resolved.ok) {
              Object.assign(taskObj, resolved.snap)
              if (
                openAttempts.length === 0 &&
                ['queued', 'waiting', 'failed', 'blocked'].includes(taskObj.phase)
              ) {
                this.restoreRoutingStateFromHistoryInTx(taskObj, [])
              }
              this.exec(
                'UPDATE tasks SET data=? WHERE id=?',
                JSON.stringify({ ...taskObj, spec: undefined }),
                tr.id,
              )
            } else if (openAttempts.length > 0) {
              if (allProvenUnstarted) {
                const ownershipOk = this.recoverPreparingAttemptsForTaskInTx(
                  taskObj,
                  openAttempts,
                  receiptsToRemove,
                  preRecoveredPreparing,
                )
                if (ownershipOk) {
                  this.blockUnstartedAttemptsInTx(
                    taskObj,
                    openAttempts.map((oa) => oa.id),
                    resolved.reason,
                  )
                }
              }
            } else if (['queued', 'waiting', 'failed'].includes(taskObj.phase)) {
              taskObj.phase = 'blocked'
              taskObj.reason = resolved.reason
              this.exec(
                "UPDATE tasks SET phase='blocked', data=? WHERE id=?",
                JSON.stringify({ ...taskObj, spec: undefined }),
                tr.id,
              )
              this.exec(
                "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'blocked',?,?)",
                tr.run,
                tr.id,
                resolved.reason,
                Date.now(),
              )
            }
          }
        }
      }
      // Round 21 P1-03, P1-04 & P2-01: Idempotent startup repair across ALL open attempts (including
      // already-v17 databases): closes stranded unstarted attempts on blocked tasks, blocks proven-
      // unstarted incompatible/unavailable-archive resumes, and re-queues proven-unstarted retries
      // whose outbox job carries a stale resume binding compared to the repaired task snapshot!
      this.repairOpenUnstartedAttemptsInTx(receiptsToRemove, preRecoveredPreparing)
      this.db
        .exec(`CREATE INDEX IF NOT EXISTS gc_reclaims_by_batch ON gc_reclaims(batch_id);
        CREATE INDEX IF NOT EXISTS cas_pending_by_claim ON cas_pending(claim_path) WHERE claim_path IS NOT NULL;
        CREATE INDEX IF NOT EXISTS sched_pending_access ON tasks((CASE WHEN json_extract(data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)) WHERE phase IN ('queued','waiting');
        CREATE INDEX IF NOT EXISTS sched_pending_run_access ON tasks(run, (CASE WHEN json_extract(data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)) WHERE phase IN ('queued','waiting');
        CREATE TABLE IF NOT EXISTS pending_versions(cls TEXT PRIMARY KEY,ver INTEGER NOT NULL DEFAULT 0);
        INSERT OR IGNORE INTO pending_versions VALUES('ro',0),('rw',0);
        CREATE TABLE IF NOT EXISTS task_deps(run TEXT NOT NULL,dep TEXT NOT NULL,task_id TEXT NOT NULL,access TEXT NOT NULL,PRIMARY KEY(run,dep,task_id));
        CREATE INDEX IF NOT EXISTS task_deps_lookup ON task_deps(run,dep,access);
        CREATE INDEX IF NOT EXISTS task_deps_by_task ON task_deps(task_id);
        CREATE TABLE IF NOT EXISTS task_dep_counts(task_id TEXT PRIMARY KEY,unfinished INTEGER NOT NULL DEFAULT 0,not_good INTEGER NOT NULL DEFAULT 0);
        DROP TRIGGER IF EXISTS task_deps_ins;
        CREATE TRIGGER task_deps_ins AFTER INSERT ON tasks
        BEGIN
          INSERT OR IGNORE INTO task_deps(run,dep,task_id,access)
          SELECT NEW.run, d.value, NEW.id, (CASE WHEN json_extract(NEW.data,'$.node.access')='rw' THEN 'rw' ELSE 'ro' END)
          FROM json_each(NEW.data,'$.node.deps') d
          WHERE json_array_length(NEW.data,'$.node.deps')>0;
          INSERT OR REPLACE INTO task_dep_counts(task_id,unfinished,not_good)
          SELECT td.task_id,
                 sum(CASE WHEN d.id IS NULL OR d.phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') THEN 1 ELSE 0 END),
                 sum(CASE WHEN d.id IS NULL OR d.phase NOT IN ('succeeded','accepted') THEN 1 ELSE 0 END)
          FROM task_deps td
          LEFT JOIN tasks d ON d.run=td.run AND d.name=td.dep
          WHERE td.task_id=NEW.id
          GROUP BY td.task_id;
          UPDATE task_dep_counts
          SET unfinished=max(0,unfinished-(CASE WHEN NEW.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') THEN 1 ELSE 0 END)),
              not_good=max(0,not_good-(CASE WHEN NEW.phase IN ('succeeded','accepted') THEN 1 ELSE 0 END))
          WHERE (NEW.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') OR NEW.phase IN ('succeeded','accepted'))
            AND task_id IN (SELECT task_id FROM task_deps WHERE run=NEW.run AND dep=NEW.name);
        END;
        DROP TRIGGER IF EXISTS task_dep_counts_upd;
        CREATE TRIGGER task_dep_counts_upd AFTER UPDATE OF phase ON tasks WHEN OLD.phase!=NEW.phase
        BEGIN
          UPDATE task_dep_counts
          SET unfinished=max(0,unfinished
                -(CASE WHEN NEW.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') THEN 1 ELSE 0 END)
                +(CASE WHEN OLD.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') THEN 1 ELSE 0 END)),
              not_good=max(0,not_good
                -(CASE WHEN NEW.phase IN ('succeeded','accepted') THEN 1 ELSE 0 END)
                +(CASE WHEN OLD.phase IN ('succeeded','accepted') THEN 1 ELSE 0 END))
          WHERE task_id IN (SELECT task_id FROM task_deps WHERE run=NEW.run AND dep=NEW.name);
        END;
        DROP TRIGGER IF EXISTS task_deps_del;
        CREATE TRIGGER task_deps_del AFTER DELETE ON tasks
        BEGIN
          DELETE FROM task_deps WHERE task_id=OLD.id;
          DELETE FROM task_dep_counts WHERE task_id=OLD.id;
          UPDATE task_dep_counts
          SET unfinished=unfinished+(CASE WHEN OLD.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') THEN 1 ELSE 0 END),
              not_good=not_good+(CASE WHEN OLD.phase IN ('succeeded','accepted') THEN 1 ELSE 0 END)
          WHERE (OLD.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') OR OLD.phase IN ('succeeded','accepted'))
            AND task_id IN (SELECT task_id FROM task_deps WHERE run=OLD.run AND dep=OLD.name);
        END;
        DELETE FROM task_deps;
        INSERT OR IGNORE INTO task_deps(run,dep,task_id,access)
        SELECT t.run, d.value, t.id, (CASE WHEN json_extract(t.data,'$.node.access')='rw' THEN 'rw' ELSE 'ro' END)
        FROM tasks t, json_each(t.data,'$.node.deps') d
        WHERE json_array_length(t.data,'$.node.deps')>0;
        DELETE FROM task_dep_counts;
        INSERT INTO task_dep_counts(task_id,unfinished,not_good)
        SELECT td.task_id,
               sum(CASE WHEN d.id IS NULL OR d.phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') THEN 1 ELSE 0 END),
               sum(CASE WHEN d.id IS NULL OR d.phase NOT IN ('succeeded','accepted') THEN 1 ELSE 0 END)
        FROM task_deps td
        LEFT JOIN tasks d ON d.run=td.run AND d.name=td.dep
        GROUP BY td.task_id;
        CREATE INDEX IF NOT EXISTS leases_by_bucket ON leases(bucket);
        CREATE TABLE IF NOT EXISTS outbox_legacy_windows(bucket TEXT NOT NULL,attempt_id TEXT NOT NULL,PRIMARY KEY(bucket,attempt_id));
        CREATE INDEX IF NOT EXISTS outbox_legacy_windows_by_attempt ON outbox_legacy_windows(attempt_id);
        DROP TRIGGER IF EXISTS outbox_legacy_ins;
        DROP TRIGGER IF EXISTS outbox_legacy_upd;
        DROP TRIGGER IF EXISTS outbox_legacy_del;
        DROP TRIGGER IF EXISTS outbox_legacy_win_o_ins;
        DROP TRIGGER IF EXISTS outbox_legacy_win_o_upd;
        DROP TRIGGER IF EXISTS outbox_legacy_win_o_del;
        DROP TRIGGER IF EXISTS outbox_legacy_win_l_ins;
        DROP TRIGGER IF EXISTS outbox_legacy_win_l_del;
        CREATE TRIGGER outbox_legacy_win_o_ins AFTER INSERT ON dispatch_outbox
        WHEN NEW.state!='closed' AND (json_extract(NEW.job,'$.providerWidth') IS NULL OR json_extract(NEW.job,'$.sourceWidth') IS NULL)
        BEGIN
          INSERT OR IGNORE INTO outbox_legacy_windows(bucket,attempt_id)
          SELECT l.bucket, NEW.attempt_id FROM leases l WHERE l.holder=NEW.attempt_id AND l.bucket LIKE 'window:%:';
        END;
        CREATE TRIGGER outbox_legacy_win_o_upd AFTER UPDATE OF state,job ON dispatch_outbox
        WHEN (OLD.state!='closed' AND (json_extract(OLD.job,'$.providerWidth') IS NULL OR json_extract(OLD.job,'$.sourceWidth') IS NULL))
          != (NEW.state!='closed' AND (json_extract(NEW.job,'$.providerWidth') IS NULL OR json_extract(NEW.job,'$.sourceWidth') IS NULL))
        BEGIN
          DELETE FROM outbox_legacy_windows WHERE attempt_id=NEW.attempt_id;
          INSERT OR IGNORE INTO outbox_legacy_windows(bucket,attempt_id)
          SELECT l.bucket, NEW.attempt_id FROM leases l
          WHERE NEW.state!='closed'
            AND (json_extract(NEW.job,'$.providerWidth') IS NULL OR json_extract(NEW.job,'$.sourceWidth') IS NULL)
            AND l.holder=NEW.attempt_id AND l.bucket LIKE 'window:%:';
        END;
        CREATE TRIGGER outbox_legacy_win_o_del AFTER DELETE ON dispatch_outbox
        BEGIN DELETE FROM outbox_legacy_windows WHERE attempt_id=OLD.attempt_id; END;
        CREATE TRIGGER outbox_legacy_win_l_ins AFTER INSERT ON leases
        WHEN NEW.bucket LIKE 'window:%:'
          AND EXISTS(SELECT 1 FROM dispatch_outbox o WHERE o.attempt_id=NEW.holder AND o.state!='closed' AND (json_extract(o.job,'$.providerWidth') IS NULL OR json_extract(o.job,'$.sourceWidth') IS NULL))
        BEGIN INSERT OR IGNORE INTO outbox_legacy_windows(bucket,attempt_id) VALUES(NEW.bucket,NEW.holder); END;
        CREATE TRIGGER outbox_legacy_win_l_del AFTER DELETE ON leases
        WHEN OLD.bucket LIKE 'window:%:'
        BEGIN DELETE FROM outbox_legacy_windows WHERE bucket=OLD.bucket AND attempt_id=OLD.holder; END;
        DELETE FROM outbox_legacy_windows;
        INSERT OR IGNORE INTO outbox_legacy_windows(bucket,attempt_id)
        SELECT l.bucket, o.attempt_id
        FROM dispatch_outbox o
        JOIN leases l ON l.holder=o.attempt_id
        WHERE o.state!='closed'
          AND l.bucket LIKE 'window:%:'
          AND (json_extract(o.job,'$.providerWidth') IS NULL OR json_extract(o.job,'$.sourceWidth') IS NULL);
        DROP TRIGGER IF EXISTS outbox_dirty_win_upd;
        DROP TRIGGER IF EXISTS outbox_dirty_win_del;
        CREATE TRIGGER outbox_dirty_win_upd AFTER UPDATE OF job ON dispatch_outbox
        WHEN NEW.state!='closed' AND (
          json_extract(OLD.job,'$.providerWidth') IS NOT json_extract(NEW.job,'$.providerWidth') OR
          json_extract(OLD.job,'$.sourceWidth') IS NOT json_extract(NEW.job,'$.sourceWidth') OR
          json_extract(OLD.job,'$.providerEpoch') IS NOT json_extract(NEW.job,'$.providerEpoch') OR
          json_extract(OLD.job,'$.sourceEpoch') IS NOT json_extract(NEW.job,'$.sourceEpoch')
        )
        BEGIN
          INSERT OR IGNORE INTO outbox_dirty_attempts(attempt_id) VALUES(NEW.attempt_id);
          INSERT OR IGNORE INTO provider_window_dirty(k)
          SELECT substr(l.bucket, 8, length(l.bucket) - 8)
          FROM leases l
          WHERE l.holder=NEW.attempt_id AND l.bucket LIKE 'window:%:';
        END;
        CREATE TRIGGER outbox_dirty_win_del AFTER DELETE ON dispatch_outbox
        WHEN OLD.state!='closed'
        BEGIN
          DELETE FROM outbox_dirty_attempts WHERE attempt_id=OLD.attempt_id;
          INSERT OR IGNORE INTO provider_window_dirty(k)
          SELECT substr(l.bucket, 8, length(l.bucket) - 8)
          FROM leases l
          WHERE l.holder=OLD.attempt_id AND l.bucket LIKE 'window:%:';
        END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_tasks_ins AFTER INSERT ON tasks WHEN NEW.phase IN ('queued','waiting')
        BEGIN
          UPDATE pending_versions SET ver=ver+1 WHERE cls=(CASE WHEN json_extract(NEW.data,'$.node.access')='rw' THEN 'rw' ELSE 'ro' END);
        END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_tasks_del AFTER DELETE ON tasks WHEN OLD.phase IN ('queued','waiting')
        BEGIN
          UPDATE pending_versions SET ver=ver+1 WHERE cls=(CASE WHEN json_extract(OLD.data,'$.node.access')='rw' THEN 'rw' ELSE 'ro' END);
        END;
        DROP TRIGGER IF EXISTS pending_ver_tasks_upd;
        CREATE TRIGGER pending_ver_tasks_upd AFTER UPDATE ON tasks WHEN OLD.phase IN ('queued','waiting') OR NEW.phase IN ('queued','waiting') OR OLD.phase!=NEW.phase
        BEGIN
          UPDATE pending_versions SET ver=ver+1
          WHERE (OLD.phase IN ('queued','waiting') OR NEW.phase IN ('queued','waiting'))
            AND cls IN (
              (CASE WHEN json_extract(OLD.data,'$.node.access')='rw' THEN 'rw' ELSE 'ro' END),
              (CASE WHEN json_extract(NEW.data,'$.node.access')='rw' THEN 'rw' ELSE 'ro' END)
            );
          UPDATE pending_versions SET ver=ver+1
          WHERE OLD.phase!=NEW.phase
            AND (OLD.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') OR NEW.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile'))
            AND cls='ro'
            AND EXISTS(
              SELECT 1 FROM task_deps td
              JOIN tasks p ON p.id=td.task_id
              WHERE td.run=NEW.run AND td.dep=NEW.name AND td.access='ro'
                AND p.phase IN ('queued','waiting')
            );
          UPDATE pending_versions SET ver=ver+1
          WHERE OLD.phase!=NEW.phase
            AND (OLD.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile') OR NEW.phase IN ('succeeded','failed','cancelled','accepted','blocked','reconcile'))
            AND cls='rw'
            AND EXISTS(
              SELECT 1 FROM task_deps td
              JOIN tasks p ON p.id=td.task_id
              WHERE td.run=NEW.run AND td.dep=NEW.name AND td.access='rw'
                AND p.phase IN ('queued','waiting')
            );
        END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_runs_upd AFTER UPDATE OF paused ON runs
        BEGIN UPDATE pending_versions SET ver=ver+1 WHERE cls IN ('ro','rw'); END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_runs_del AFTER DELETE ON runs
        BEGIN UPDATE pending_versions SET ver=ver+1 WHERE cls IN ('ro','rw'); END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_specs_upd AFTER UPDATE ON run_specs
        BEGIN UPDATE pending_versions SET ver=ver+1 WHERE cls IN ('ro','rw'); END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_specs_del AFTER DELETE ON run_specs
        BEGIN UPDATE pending_versions SET ver=ver+1 WHERE cls IN ('ro','rw'); END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_callers_upd AFTER UPDATE ON run_callers
        BEGIN UPDATE pending_versions SET ver=ver+1 WHERE cls IN ('ro','rw'); END;
        CREATE TRIGGER IF NOT EXISTS pending_ver_callers_del AFTER DELETE ON run_callers
        BEGIN UPDATE pending_versions SET ver=ver+1 WHERE cls IN ('ro','rw'); END;
        CREATE TRIGGER IF NOT EXISTS release_slot AFTER DELETE ON leases WHEN OLD.bucket IS NOT NULL
        BEGIN UPDATE slot_counts SET used=used-1 WHERE bucket=OLD.bucket; END;
        CREATE TABLE IF NOT EXISTS host_open_lanes(host TEXT PRIMARY KEY,used INTEGER NOT NULL DEFAULT 0 CHECK(used>=0));
        DROP TRIGGER IF EXISTS host_open_lanes_ins;
        DROP TRIGGER IF EXISTS host_open_lanes_upd_close;
        DROP TRIGGER IF EXISTS host_open_lanes_upd_reopen;
        DROP TRIGGER IF EXISTS host_open_lanes_upd_host;
        DROP TRIGGER IF EXISTS host_open_lanes_del;
        CREATE TRIGGER host_open_lanes_ins AFTER INSERT ON host_attempts WHEN NEW.closed=0
        BEGIN
          INSERT INTO host_open_lanes(host,used) VALUES(NEW.host,1) ON CONFLICT(host) DO UPDATE SET used=used+1;
          UPDATE hosts SET used_lanes=used_lanes+1 WHERE id=NEW.host;
        END;
        CREATE TRIGGER host_open_lanes_upd_close AFTER UPDATE OF closed,host ON host_attempts WHEN OLD.closed=0 AND NEW.closed=1
        BEGIN
          UPDATE host_open_lanes SET used=max(0,used-1) WHERE host=OLD.host;
          UPDATE hosts SET used_lanes=max(0,used_lanes-1) WHERE id=OLD.host;
        END;
        CREATE TRIGGER host_open_lanes_upd_reopen AFTER UPDATE OF closed,host ON host_attempts WHEN OLD.closed=1 AND NEW.closed=0
        BEGIN
          INSERT INTO host_open_lanes(host,used) VALUES(NEW.host,1) ON CONFLICT(host) DO UPDATE SET used=used+1;
          UPDATE hosts SET used_lanes=used_lanes+1 WHERE id=NEW.host;
        END;
        CREATE TRIGGER host_open_lanes_upd_host AFTER UPDATE OF host ON host_attempts WHEN OLD.closed=0 AND NEW.closed=0 AND OLD.host!=NEW.host
        BEGIN
          UPDATE host_open_lanes SET used=max(0,used-1) WHERE host=OLD.host;
          UPDATE hosts SET used_lanes=max(0,used_lanes-1) WHERE id=OLD.host;
          INSERT INTO host_open_lanes(host,used) VALUES(NEW.host,1) ON CONFLICT(host) DO UPDATE SET used=used+1;
          UPDATE hosts SET used_lanes=used_lanes+1 WHERE id=NEW.host;
        END;
        CREATE TRIGGER host_open_lanes_del AFTER DELETE ON host_attempts WHEN OLD.closed=0
        BEGIN
          UPDATE host_open_lanes SET used=max(0,used-1) WHERE host=OLD.host;
          UPDATE hosts SET used_lanes=max(0,used_lanes-1) WHERE id=OLD.host;
        END;
        DELETE FROM host_open_lanes;
        INSERT INTO host_open_lanes(host,used) SELECT host,count(*) FROM host_attempts WHERE closed=0 GROUP BY host;
        UPDATE hosts SET used_lanes=coalesce((SELECT used FROM host_open_lanes WHERE host=hosts.id), 0);
        CREATE INDEX IF NOT EXISTS hosts_attachable
          ON hosts(domain, state, used_lanes, created, id)
          WHERE state IN ('starting','running') AND used_lanes < width;
        INSERT OR IGNORE INTO leases(k,holder,bucket)
        SELECT 'writer_slot:' || a.id, a.id, 'writer_slot:'
        FROM attempts a
        JOIN dispatch_outbox o ON o.attempt_id=a.id
        WHERE a.closed=0 AND o.state!='closed' AND json_extract(o.job, '$.workspace.writer')=1;
        DELETE FROM slot_counts;
        INSERT INTO slot_counts SELECT bucket,count(*) FROM leases WHERE bucket IS NOT NULL GROUP BY bucket;
        PRAGMA user_version=17`)
      // R29 P2-06: Seed missing `provider_window_bursts` rows (including `min_width=0` sentinel
      // when all open siblings are legacy) for active upgraded windows so admission polling
      // avoids O(pending * open) `minOpenAdmittedWidth()` scans before completion #1!
      for (const wr of this.rows(
        "SELECT bucket FROM slot_counts WHERE bucket LIKE 'window:%:' AND used > 0",
      ) as { bucket: string }[]) {
        const k = wr.bucket.slice(7, -1)
        if (this.row('SELECT 1 FROM provider_window_bursts WHERE k=?', k)) continue
        const existingWin = this.row('SELECT epoch FROM provider_windows WHERE k=?', k) as
          | { epoch: number }
          | undefined
        const winEpoch = existingWin?.epoch ?? 0
        const minW = this.minOpenAdmittedWidth(k, !k.includes('/'), winEpoch)
        const hasLeg = this.hasOpenLegacyOnWindow(k)
        this.exec(
          'INSERT OR IGNORE INTO provider_window_bursts VALUES(?,?,?,?,?,?)',
          k,
          winEpoch,
          Number.isFinite(minW) ? minW : 0,
          null,
          0,
          !existingWin && hasLeg ? 1 : 0,
        )
      }
    })
    // R37 P1-01: Delete recovered allocation receipts ONLY AFTER the outermost SQLite transaction
    // commits so a crash or rollback before commit never loses a receipt!
    for (const aid of receiptsToRemove) removeAllocReceipt(aid)
  }
  private isAttemptProvenUnstarted(
    attemptId: string,
    outboxState: string | null,
    jobJson?: string | null,
    allowDraining = false,
  ): boolean {
    if (outboxState === 'preparing') return true
    if (outboxState !== 'pending') return false
    const folder = dir(attemptId)
    // R38 P1-07: Use throwing metadata probes (`probeFileExistsStrict`) so filesystem lookup errors
    // NEVER collapse into `false` and falsely prove non-launch!
    if (
      probeFileExistsStrict(join(folder, 'claimed')) ||
      probeFileExistsStrict(join(folder, 'result')) ||
      probeFileExistsStrict(join(folder, 'cgroup'))
    ) {
      return false
    }
    if (!probeFileExistsStrict(join(folder, 'job'))) return true
    // Crash window after writing `job` before host launched/claimed:
    // proven unstarted if the assigned host NEVER launched (no `group_id` AND no `owner` file),
    // is already marked `dead`, or (`allowDraining`) entered draining before this lane was ever
    // submitted on the synced host socket while `claimed`/`result`/`cgroup` were never created!
    let hostId: string | undefined
    if (jobJson) {
      try {
        const parsed = JSON.parse(jobJson)
        if (typeof parsed?.hostId === 'string' && parsed.hostId) hostId = parsed.hostId
      } catch {}
    }
    if (!hostId) {
      const ha = this.row('SELECT host FROM host_attempts WHERE attempt=?', attemptId) as
        | { host: string }
        | undefined
      hostId = ha?.host
    }
    if (!hostId) return false
    const h = this.row('SELECT state, group_id FROM hosts WHERE id=?', hostId) as
      | { state: string; group_id: string | null }
      | undefined
    const hasOwner = probeFileExistsStrict(join(dir(hostId), 'owner'))
    if (!h) return !hasOwner
    // R46 P1-02 & R47 P1-04: A dead host with `group_id = NULL` OR a malformed `group_id` while
    // an `owner` file exists has NOT proven process exit — validate `isValidHostGroup()`!
    const hasValidGroup = Boolean(h.group_id && isValidHostGroup(hostId, h.group_id))
    if (h.state === 'dead') return hasValidGroup || !hasOwner
    if (allowDraining && h.state === 'draining') return true
    return !h.group_id && !hasOwner
  }
  private closeAndRefundUnstartedAttemptInTx(
    attemptId: string,
    outcome: string,
    reason: string,
    now: number,
    winJob?: Job,
    cfg?: Config,
  ) {
    const upd = this.exec(
      'UPDATE attempts SET closed=1,outcome=? WHERE id=? AND closed=0',
      outcome,
      attemptId,
    )
    this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", attemptId)
    this.exec('DELETE FROM outbox_dirty_attempts WHERE attempt_id=?', attemptId)
    if (upd.changes === 1) {
      for (const b of this.rows('SELECT * FROM reserved WHERE attempt=?', attemptId)) {
        this.exec('UPDATE funds SET held=held-? WHERE k=?', b.amount, b.k)
      }
    }
    this.exec(
      'UPDATE actions SET state=?,detail=?,at=? WHERE attempt=?',
      outcome,
      reason,
      now,
      attemptId,
    )
    const hadWindowLease = Boolean(
      this.row(
        "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
        attemptId,
      ),
    )
    this.exec('DELETE FROM leases WHERE holder=?', attemptId)
    if (hadWindowLease) this.releaseWindowBurstOnAttemptClose(attemptId, winJob, cfg)
  }
  private blockUnstartedAttemptsInTx(
    taskObj: Task,
    attemptIds: string[],
    reason: string,
    emitBlockedEvent = true,
  ) {
    const now = Date.now()
    const isCancelling = taskObj.phase === 'cancelling' || taskObj.phase === 'cancelled'
    const outcome = isCancelling ? 'cancelled' : 'resume_incompatible'
    const nextPhase = isCancelling ? 'cancelled' : 'blocked'
    const nextReason = isCancelling ? 'Cancelled' : reason
    for (const attemptId of attemptIds) {
      this.closeAndRefundUnstartedAttemptInTx(attemptId, outcome, nextReason, now)
    }
    this.exec('DELETE FROM leases WHERE holder=?', taskObj.id)
    const wasSamePhase = taskObj.phase === nextPhase
    taskObj.phase = nextPhase
    taskObj.reason = nextReason
    delete taskObj.needsReverify
    this.exec(
      'UPDATE tasks SET phase=?, data=? WHERE id=?',
      nextPhase,
      JSON.stringify({ ...taskObj, spec: undefined }),
      taskObj.id,
    )
    if (isCancelling || (emitBlockedEvent && !wasSamePhase)) {
      this.exec(
        'INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)',
        taskObj.run,
        taskObj.id,
        nextPhase,
        nextReason,
        now,
      )
    }
  }
  private restoreRoutingStateFromHistoryInTx(taskObj: Task, discardedAttemptIds: string[]) {
    const discarded = new Set(discardedAttemptIds)
    const histRows = this.rows(
      `SELECT a.id, a.endpoint, a.outcome, o.job, ac.state AS action_state
       FROM attempts a
       LEFT JOIN dispatch_outbox o ON o.attempt_id = a.id
       LEFT JOIN actions ac ON ac.attempt = a.id
       WHERE a.task = ?
       ORDER BY a.n ASC, a.rowid ASC`,
      taskObj.id,
    ) as {
      id: string
      endpoint: string
      outcome: string | null
      job: string | null
      action_state: string | null
    }[]
    // R33 P1-02: Decouple continuation evidence (`ref`) from routing accounting (`prev`/`floor`/
    // `switches`/`upgrades`/`firstReserve`/`tries`) so unstarted recovery NEVER resurrects an
    // obsolete pre-revision review reference after coordinator revision or dependency retry!
    let liveDepsByName: Map<string, Task> | undefined
    if (taskObj.node.deps.length > 0) {
      liveDepsByName = new Map(
        this.depTasks(taskObj.run, taskObj.node.deps, { spec: taskObj.spec }).map((d) => [
          d.node.id,
          d,
        ]),
      )
    }
    let hasExplicitClearedPriorRef = false
    for (const hr of histRows) {
      if (!discarded.has(hr.id) || !hr.job) continue
      try {
        const dj = JSON.parse(hr.job)
        if (dj && typeof dj === 'object' && 'priorRef' in dj) {
          hasExplicitClearedPriorRef = dj.priorRef === undefined || dj.priorRef === null
          break
        }
      } catch {}
    }
    const depSnapshotsMatchLive = (hrJob?: Job): boolean => {
      if (!liveDepsByName) return true
      if (!hrJob?.depSnapshots) return false
      for (const depName of taskObj.node.deps) {
        const snap = hrJob.depSnapshots[depName]
        const live = liveDepsByName.get(depName)
        if (!snap || !live) return false
        if ((snap.ref ?? null) !== (live.ref ?? null) || snap.epoch !== live.epoch) return false
      }
      return true
    }
    let prevSource: string | undefined
    let floor = 0
    let switches = 0
    let upgrades = 0
    let firstReserve: number | undefined
    let lastRef: string | undefined
    let validTries = 0
    for (const hr of histRows) {
      if (
        discarded.has(hr.id) ||
        hr.outcome === 'resume_binding_mismatch' ||
        hr.outcome === 'missing_writer_binding' ||
        hr.outcome === 'host_unstarted'
      )
        continue
      let hrJob: Job | undefined
      if (hr.job) {
        try {
          hrJob = JSON.parse(hr.job)
        } catch {}
      }
      // Round 23 P2-01: Exclude proven pre-dispatch failures carrying a mismatched historical
      // resume binding from routing-state calculations while preserving legitimate execution accounting!
      const isPreDispatchFailure =
        hr.action_state === 'prepare_failed' ||
        hr.action_state === 'environment_changed' ||
        hr.action_state === 'local_backpressure' ||
        hr.outcome === 'prepare' ||
        hr.outcome === 'environment_changed' ||
        hr.outcome === 'local_backpressure'
      const hasMismatchedBinding =
        Boolean(taskObj.spec.resume && taskObj.resumeFrom && hrJob) &&
        (hrJob!.resumeFrom !== taskObj.resumeFrom ||
          hrJob!.session !== taskObj.resumeSession ||
          hrJob!.source !== taskObj.resumeSource ||
          stable(hrJob!.previousUsage ?? null) !== stable(taskObj.resumeUsage ?? null))
      if (isPreDispatchFailure && hasMismatchedBinding) continue
      const src = hrJob?.source ?? hr.endpoint
      const tier = typeof hrJob?.endpoint?.tier === 'number' ? hrJob.endpoint.tier : 0
      if (firstReserve === undefined && hrJob?.endpoint) {
        firstReserve = hrJob.endpoint.pricing?.reserve ?? 0
      }
      if (prevSource && src !== prevSource) switches++
      if (floor && tier > floor) upgrades++
      prevSource = src
      if (tier > 0) floor = tier
      if (!hasExplicitClearedPriorRef && depSnapshotsMatchLive(hrJob)) {
        lastRef = hr.id
      }
      if (hr.outcome !== 'environment_changed' && hr.outcome !== 'local_backpressure') validTries++
    }
    taskObj.prev = prevSource
    taskObj.floor = floor
    taskObj.switches = switches
    taskObj.upgrades = upgrades
    taskObj.firstReserve = firstReserve
    taskObj.ref = lastRef
    if (lastRef === undefined && !taskObj.work?.writer) {
      taskObj.summary = undefined
      taskObj.changes = undefined
    }
    taskObj.tries = validTries
  }
  private requeueUnstartedAttemptsInTx(
    taskObj: Task,
    attemptIds: string[],
    reason: string,
    outcome = 'resume_binding_mismatch',
    winJob?: Job,
    cfg?: Config,
  ) {
    const now = Date.now()
    // Round 22 P1-01: Cancellation ALWAYS takes precedence over mismatch requeue — NEVER
    // resurrect a `cancelling` task back to `queued`!
    if (taskObj.phase === 'cancelling') {
      for (const attemptId of attemptIds) {
        this.closeAndRefundUnstartedAttemptInTx(
          attemptId,
          'cancelled',
          'Cancelled',
          now,
          winJob?.attempt === attemptId ? winJob : undefined,
          cfg,
        )
      }
      this.exec('DELETE FROM leases WHERE holder=?', taskObj.id)
      taskObj.phase = 'cancelled'
      taskObj.reason = 'Cancelled'
      delete taskObj.needsReverify
      this.exec(
        "UPDATE tasks SET phase='cancelled', data=? WHERE id=?",
        JSON.stringify({ ...taskObj, spec: undefined }),
        taskObj.id,
      )
      this.exec(
        "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'cancelled',?,?)",
        taskObj.run,
        taskObj.id,
        'Cancelled',
        now,
      )
      return
    }
    for (const attemptId of attemptIds) {
      this.closeAndRefundUnstartedAttemptInTx(
        attemptId,
        outcome,
        reason,
        now,
        winJob?.attempt === attemptId ? winJob : undefined,
        cfg,
      )
    }
    this.exec('DELETE FROM leases WHERE holder=?', taskObj.id)
    // Round 22 & 23 P2-01: Restore routing state (`prev`, `floor`, `switches`, `upgrades`, `firstReserve`,
    // `ref`, `tries`) from valid preceding attempt history while preserving monotonic `attemptSeq` & `epoch`!
    this.restoreRoutingStateFromHistoryInTx(taskObj, attemptIds)
    if (outcome === 'missing_writer_binding') {
      // Never resurrect an earlier review's `ref` or `summary` after a writer revision!
      this.clearObsoleteReviewFields(taskObj)
    }
    taskObj.phase = 'queued'
    taskObj.reason = reason
    this.exec(
      "UPDATE tasks SET phase='queued', data=? WHERE id=?",
      JSON.stringify({ ...taskObj, spec: undefined }),
      taskObj.id,
    )
    this.exec(
      "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'queued',?,?)",
      taskObj.run,
      taskObj.id,
      reason,
      now,
    )
    const cls: 'ro' | 'rw' = taskObj.node.access === 'rw' ? 'rw' : 'ro'
    if (cls === 'ro') this._pendingRoVersion++
    else this._pendingRwVersion++
    this._pendingClassCache[cls] = undefined
    this._pendingDelta[cls] = undefined
  }
  // R41 P2-13: Pre-probe pre-v15 legacy reader workspace `originKind` OUTSIDE `BEGIN IMMEDIATE`
  // so historical linked-worktree migration never runs Git subprocesses under SQLite's write lock!
  private probeLegacyV14ReaderKindsOutsideTx(): Map<string, 'repo' | 'git' | 'copy'> {
    const out = new Map<string, 'repo' | 'git' | 'copy'>()
    const probe = (w: any, repoPath?: string) => {
      if (!w || typeof w !== 'object' || w.kind !== 'reader' || w.originKind) return
      if (typeof w.path !== 'string' || !w.path) return
      const key = (repoPath ?? '') + '\0' + w.path
      if (out.has(key)) return
      try {
        if (repoPath) {
          out.set(key, inferReaderOriginKind(repoPath, w.path))
        } else if (w.path.startsWith(join(state, 'copies') + sep)) {
          out.set(key, 'copy')
        } else if (w.path.startsWith(join(state, 'worktrees') + sep)) {
          out.set(key, 'git')
        } else {
          out.set(key, 'repo')
        }
      } catch (e) {
        // R42 P2-13: Never permanently misclassify a legacy reader as `'repo'` after a transient
        // Git/FS probe failure! Deterministic `copies/` and `worktrees/` paths resolve by prefix,
        // while ambiguous external paths propagate transient errors rather than persisting bad state.
        if (w.path.startsWith(join(state, 'copies') + sep)) {
          out.set(key, 'copy')
        } else if (w.path.startsWith(join(state, 'worktrees') + sep)) {
          out.set(key, 'git')
        } else if (isTransientFsError(e)) {
          throw e
        } else {
          out.set(key, 'repo')
        }
      }
    }
    // R43 P2-13: Isolate JSON.parse syntax errors ONLY — NEVER swallow transient FS/Git errors
    // thrown by `probe()` on ambiguous external paths (which would otherwise persist `'repo'`)!
    for (const tr of this.rows('SELECT data FROM tasks') as { data: string }[]) {
      let parsed: any
      try {
        parsed = JSON.parse(tr.data)
      } catch {
        continue
      }
      probe(parsed?.work)
    }
    for (const orow of this.rows(
      'SELECT job FROM dispatch_outbox WHERE job IS NOT NULL',
    ) as { job: string }[]) {
      let jb: any
      try {
        jb = JSON.parse(orow.job)
      } catch {
        continue
      }
      probe(jb?.workspace, jb?.repo?.path)
    }
    return out
  }
  // R40 P2-11: Probe open preparing allocations BEFORE acquiring SQLite's `BEGIN IMMEDIATE` write
  // lock so reading up to 64 MiB Copy manifests or spawning Git commands never blocks other writers!
  private probeOpenPreparingAllocationsOutsideTx(): Map<
    string,
    { ok: true; rec: RecoveredAllocation } | { ok: false }
  > {
    const out = new Map<string, { ok: true; rec: RecoveredAllocation } | { ok: false }>()
    const rows = this.rows(
      `SELECT a.id, a.task, o.job, t.data AS task_data
       FROM attempts a
       JOIN dispatch_outbox o ON o.attempt_id = a.id
       JOIN tasks t ON t.id = a.task
       WHERE a.closed = 0 AND o.state = 'preparing'`,
    ) as { id: string; task: string; job: string | null; task_data: string }[]
    for (const r of rows) {
      let tWork: WorkspaceLease | undefined
      try {
        tWork = JSON.parse(r.task_data)?.work
      } catch {}
      if (tWork && tWork.writer && tWork.kind !== 'preparing') continue
      let job: Job | undefined
      if (r.job) {
        try {
          job = JSON.parse(r.job)
        } catch {}
      }
      try {
        let rec: RecoveredAllocation
        if (job?.repo) {
          rec = recoverAllocatedWorkspace(job.repo, r.id, r.task)
        } else {
          // R39 P1-09: Even when outbox job lacks `repo`, check receipt AND probe deterministic
          // task workspace locations so an existing published workspace is NEVER treated as absent!
          rec = inspectAllocReceipt(r.id, r.task)
          if (rec.state === 'absent') {
            for (const detPath of [
              join(state, 'copies', r.task),
              join(state, 'worktrees', r.task),
            ]) {
              if (probeFileExistsStrict(detPath)) {
                rec = {
                  state: 'unverifiable',
                  path: detPath,
                  reason: 'Published workspace exists but outbox job lacks repository metadata',
                }
                break
              }
            }
          }
        }
        out.set(r.id, { ok: true, rec })
      } catch {
        // Transient lookup error -> leave attempt open for scheduler retry!
        out.set(r.id, { ok: false })
      }
    }
    return out
  }
  // R38 P1-03 & P1-05, R40 P1-05 & P2-11: Shared preparing-attempt ownership recovery helper used
  // by BOTH pre-v17 migration AND `repairOpenUnstartedAttemptsInTx()`. Consumes pre-probed results
  // collected outside `BEGIN IMMEDIATE` (returning `false` if unavailable/transient so no heavy
  // FS/Git I/O runs under the SQLite write lock), and aligns `taskObj.ref = oa.id` when escalating
  // unverifiable allocations to `reconcile`!
  private recoverPreparingAttemptsForTaskInTx(
    taskObj: Task,
    openAttempts: { id: string; outbox_state: string | null; job: string | null }[],
    receiptsToRemove: string[],
    preRecovered?: Map<string, { ok: true; rec: RecoveredAllocation } | { ok: false }>,
  ): boolean {
    if (taskObj.work && taskObj.work.writer && taskObj.work.kind !== 'preparing') return true
    for (const oa of openAttempts) {
      if (oa.outbox_state !== 'preparing') continue
      const probed = preRecovered?.get(oa.id)
      if (!probed || !probed.ok) {
        // Transient lookup error or newly created concurrent attempt not in pre-scan:
        // leave preparing attempt open for async scheduler retry without running FS/Git under lock!
        return false
      }
      const rec = probed.rec
      if (rec.state === 'unverifiable') {
        const reason = 'UNVERIFIABLE_ALLOCATION: ' + rec.reason + ' (' + rec.path + ')'
        // R40 P1-05: Align `taskObj.ref` to the open attempt so operator reconciliation succeeds
        // even for historical blocked/cancelled tasks whose `ref` was missing or stale!
        taskObj.ref = oa.id
        taskObj.phase = 'reconcile'
        taskObj.reason = reason
        this.exec(
          "UPDATE tasks SET phase='reconcile', data=? WHERE id=?",
          JSON.stringify({ ...taskObj, spec: undefined }),
          taskObj.id,
        )
        this.exec(
          "UPDATE actions SET state='uncertain',detail=?,at=? WHERE attempt=?",
          reason,
          Date.now(),
          oa.id,
        )
        this.exec(
          "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'reconcile',?,?)",
          taskObj.run,
          taskObj.id,
          reason,
          Date.now(),
        )
        return false
      }
      if (rec.state === 'found') {
        taskObj.work = rec.workspace
        this.exec(
          'UPDATE tasks SET data=? WHERE id=?',
          JSON.stringify({ ...taskObj, spec: undefined }),
          taskObj.id,
        )
        if (rec.hasReceipt) receiptsToRemove.push(oa.id)
      }
    }
    return true
  }
  private repairOpenUnstartedAttemptsInTx(
    receiptsToRemove: string[] = [],
    preRecovered?: Map<string, { ok: true; rec: RecoveredAllocation } | { ok: false }>,
  ) {
    // Round 23 P1-01: Restore `cancelled` on any historical v17 task previously resurrected to
    // `queued`/`waiting` by an earlier `RESUME_BINDING_MISMATCH` recovery after a confirmed
    // cancellation (with zero open attempts and no subsequent legitimate retry/admission).
    // Never refunds already-closed attempts a second time!
    const resurrectedCandidates = this.rows(
      `SELECT t.id, t.run, t.data
       FROM tasks t
       WHERE t.phase IN ('queued', 'waiting')
         AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.task = t.id AND a.closed = 0)
         AND EXISTS (
           SELECT 1 FROM attempts a2 WHERE a2.task = t.id AND a2.outcome = 'resume_binding_mismatch'
         )`,
    ) as { id: string; run: string; data: string }[]
    for (const rc of resurrectedCandidates) {
      const lastCancel = this.row(
        "SELECT max(seq) AS seq FROM events WHERE run=? AND ((kind='cancelling' AND task=?) OR kind='cancel')",
        rc.run,
        rc.id,
      ) as { seq: number | null } | undefined
      if (!lastCancel || lastCancel.seq == null) continue
      const afterEvs = this.rows(
        'SELECT task, kind, detail FROM events WHERE run=? AND seq>? ORDER BY seq ASC',
        rc.run,
        lastCancel.seq,
      ) as { task: string | null; kind: string; detail: string | null }[]
      const sawMismatchRequeue = afterEvs.some(
        (e) =>
          e.task === rc.id &&
          e.kind === 'queued' &&
          typeof e.detail === 'string' &&
          e.detail.startsWith('RESUME_BINDING_MISMATCH'),
      )
      const LEGIT_POST_CANCEL_EVENTS = new Set([
        'retry',
        'preparing',
        'running',
        'succeeded',
        'accepted',
        'applied',
        'integrated',
        'reconcile',
      ])
      const sawLegitActivity = afterEvs.some(
        (e) =>
          e.kind === 'retry' ||
          (e.task === rc.id && LEGIT_POST_CANCEL_EVENTS.has(e.kind)),
      )
      if (!sawMismatchRequeue || sawLegitActivity) continue
      let tObj: Task
      try {
        tObj = JSON.parse(rc.data)
      } catch {
        continue
      }
      const now = Date.now()
      this.exec('DELETE FROM leases WHERE holder=?', rc.id)
      tObj.phase = 'cancelled'
      tObj.reason = 'Cancelled'
      delete tObj.needsReverify
      this.exec(
        "UPDATE tasks SET phase='cancelled', data=? WHERE id=?",
        JSON.stringify({ ...tObj, spec: undefined }),
        rc.id,
      )
      this.exec(
        "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'cancelled','Cancelled',?)",
        rc.run,
        rc.id,
        now,
      )
    }

    // Round 24 P2-01: Repair stale routing constraints on already-v17 tasks whose mismatched
    // attempts were already closed/refunded (with zero open attempts), without touching refunds
    // or monotonic physical counters!
    const routingRepairCandidates = this.rows(
      `SELECT t.id, t.data
       FROM tasks t
       WHERE t.phase IN ('queued', 'waiting', 'failed', 'blocked')
         AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.task = t.id AND a.closed = 0)
         AND EXISTS (
           SELECT 1
           FROM attempts a2
           LEFT JOIN actions ac ON ac.attempt = a2.id
           WHERE a2.task = t.id
             AND (
               a2.outcome IN ('resume_binding_mismatch', 'prepare', 'environment_changed')
               OR ac.state IN ('prepare_failed', 'environment_changed')
             )
         )`,
    ) as { id: string; data: string }[]
    for (const rrc of routingRepairCandidates) {
      let tObj: Task
      try {
        tObj = this.decode(rrc)
      } catch {
        continue
      }
      if (!tObj.spec.resume || !tObj.resumeFrom || !tObj.resumeSession || !tObj.resumeSource) {
        continue
      }
      const before = stable([
        tObj.prev,
        tObj.floor,
        tObj.switches,
        tObj.upgrades,
        tObj.firstReserve,
        tObj.ref,
        tObj.tries,
      ])
      this.restoreRoutingStateFromHistoryInTx(tObj, [])
      const after = stable([
        tObj.prev,
        tObj.floor,
        tObj.switches,
        tObj.upgrades,
        tObj.firstReserve,
        tObj.ref,
        tObj.tries,
      ])
      if (after !== before) {
        this.exec(
          'UPDATE tasks SET data=? WHERE id=?',
          JSON.stringify({ ...tObj, spec: undefined }),
          rrc.id,
        )
      }
    }

    const openRows = this.rows(
      'SELECT a.id, a.task, o.state AS outbox_state, o.job FROM attempts a LEFT JOIN dispatch_outbox o ON o.attempt_id=a.id WHERE a.closed=0 ORDER BY a.rowid ASC',
    ) as { id: string; task: string; outbox_state: string | null; job: string | null }[]
    if (!openRows.length) return
    for (const oa of openRows) {
      let provenUnstarted = false
      try {
        provenUnstarted = this.isAttemptProvenUnstarted(oa.id, oa.outbox_state, oa.job)
      } catch {
        // R38 P1-07: Transient probe failure leaves attempt open for scheduler retry!
        continue
      }
      if (!provenUnstarted) continue
      const tRow = this.row('SELECT data FROM tasks WHERE id=?', oa.task)
      if (!tRow) continue
      let t: Task
      try {
        t = this.decode(tRow)
      } catch {
        continue
      }
      let job: Job | undefined
      if (oa.job) {
        try {
          job = JSON.parse(oa.job)
        } catch {}
      }
      // R36 P1-05, R37 P1-01/P1-02/P1-03, R38 P1-05 & R39 P1-09: Invoke ownership recovery for
      // EVERY preparing attempt (including when `t.work` is a `preparing` placeholder!) before
      // closing any stranded attempt!
      if (oa.outbox_state === 'preparing') {
        if (!this.recoverPreparingAttemptsForTaskInTx(t, [oa], receiptsToRemove, preRecovered)) {
          continue
        }
      }
      if (t.phase === 'blocked' || t.phase === 'cancelled') {
        this.blockUnstartedAttemptsInTx(
          t,
          [oa.id],
          t.reason ?? 'Closed stranded unstarted attempt on blocked task',
          false,
        )
        continue
      }
      if (!job) continue
      // R27 P1-01: Re-admit proven-unstarted pre-upgrade dependent readers lacking a required
      // writer checkpoint binding (`expectedWriter` / `depSnapshots`) so they re-bind cleanly!
      if (!t.spec.resume && !job.workspace?.writer && t.node.deps.length > 0) {
        const readerVerdict = this.inspectOutstandingDependentReaderJob(t, job)
        if (!readerVerdict.ok) {
          this.requeueUnstartedAttemptsInTx(
            t,
            [oa.id],
            readerVerdict.reason,
            'missing_writer_binding',
          )
        }
        continue
      }
      if (!t.spec.resume) continue
      if (
        this.isResumeEligibleTask(t, job.workspace?.writer) &&
        (!t.resumeFrom || !t.resumeSession || !t.resumeSource)
      ) {
        const resolved = this.resolveLegacyResumeSnapshotInTx(t)
        if (resolved.ok) {
          Object.assign(t, resolved.snap)
          this.exec(
            'UPDATE tasks SET data=? WHERE id=?',
            JSON.stringify({ ...t, spec: undefined }),
            t.id,
          )
        }
      }
      // R55 P1-04: Guard archive probe inside startup resume repair so an inaccessible prior
      // archive on one pending resume never aborts Store initialization / scheduler startup!
      let verdict
      try {
        verdict = this.inspectOutstandingResumeJob(t, job)
      } catch (e) {
        if (isTransientFsError(e)) continue
        throw e
      }
      if (verdict.ok) continue
      if (verdict.action === 'requeue') {
        this.requeueUnstartedAttemptsInTx(t, [oa.id], verdict.reason)
      } else {
        this.blockUnstartedAttemptsInTx(t, [oa.id], verdict.reason, true)
      }
    }
  }
  isResumeArchiveReady(t: Task): boolean {
    if (!t.spec.resume) return true
    if (!t.resumeFrom || !t.resumeSession) return false
    const priorRow = this.row('SELECT data FROM tasks WHERE id=?', t.spec.resume)
    const prior = priorRow ? this.decode(priorRow) : undefined
    // R54 P1-06 & R55 P2-13: Require a genuine regular file (`probeRegularFileExistsStrict`)
    // while propagating operational lookup failures (`EIO`/`EMFILE`) for retry!
    return (
      probeRegularFileExistsStrict(join(dir(t.resumeFrom), 'native-session')) &&
      (!prior ||
        prior.ref !== t.resumeFrom ||
        prior.archiveState === 'ready' ||
        prior.resumable === true)
    )
  }
  inspectOutstandingResumeJob(
    t: Task,
    j: Job,
    opts: { checkArchive?: boolean } = {},
  ): { ok: true } | { ok: false; action: 'block' | 'requeue'; reason: string } {
    if (!t.spec.resume) return { ok: true }
    if (!this.isResumeEligibleTask(t, j.workspace?.writer)) {
      return {
        ok: false,
        action: 'block',
        reason: 'RESUME_INCOMPATIBLE: resume requires single read-only workflow',
      }
    }
    if (!t.resumeFrom || !t.resumeSession || !t.resumeSource) {
      return {
        ok: false,
        action: 'block',
        reason: 'AMBIGUOUS_LEGACY_RESUME: missing authoritative immutable resume binding',
      }
    }
    if (opts.checkArchive !== false && !this.isResumeArchiveReady(t)) {
      return {
        ok: false,
        action: 'block',
        reason: 'SESSION_ARCHIVE_UNAVAILABLE: native session archive is not ready or failed',
      }
    }
    if (
      j.resumeFrom !== t.resumeFrom ||
      j.session !== t.resumeSession ||
      j.source !== t.resumeSource ||
      stable(j.previousUsage ?? null) !== stable(t.resumeUsage ?? null)
    ) {
      return {
        ok: false,
        action: 'requeue',
        reason: 'RESUME_BINDING_MISMATCH: attempt binding differs from authoritative task snapshot',
      }
    }
    return { ok: true }
  }
  isResumeAllowedForJob(t: Task, j: Job): boolean {
    return this.inspectOutstandingResumeJob(t, j).ok
  }
  isJobProvenUnstarted(j: Job, outboxState?: string | null, allowDraining = false): boolean {
    const st =
      outboxState ??
      (
        this.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', j.attempt) as
          | { state: string }
          | undefined
      )?.state ??
      null
    return this.isAttemptProvenUnstarted(j.attempt, st, JSON.stringify(j), allowDraining)
  }
  blockIncompatibleAttempt(j: Job, reason: string, recoveredWork?: WorkspaceLease): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (!active(t) && t.phase !== 'blocked' && t.phase !== 'cancelled') return false
      const outbox = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      if (!outbox || !this.isAttemptProvenUnstarted(j.attempt, outbox.state, outbox.job)) {
        return false
      }
      // R38 P1-01: Atomically persist recovered workspace ownership inside the same transaction
      // as blocked/cancelled attempt closure so ownership can NEVER be dropped!
      if (
        recoveredWork &&
        recoveredWork.writer &&
        recoveredWork.kind !== 'preparing' &&
        (!t.work || !t.work.writer || t.work.kind === 'preparing')
      ) {
        t.work = recoveredWork
      }
      this.blockUnstartedAttemptsInTx(
        t,
        [j.attempt],
        reason,
        t.phase !== 'blocked' && t.phase !== 'cancelled',
      )
      return true
    })
  }
  private expectedWriterForDependentReaderInTx(
    t: Task,
    depsInput?: Task[],
  ): { task: Task; workspace: WorkspaceLease; digest: string } | undefined {
    if (t.node.access === 'rw' || t.spec.resume || !t.node.deps.length) return undefined
    const deps = depsInput ?? this.depTasks(t.run, t.node.deps, { spec: t.spec })
    const writerDeps = deps.filter((d) => d.work?.writer)
    if (writerDeps.length !== 1) return undefined
    const w = writerDeps[0]
    if (!w.work || w.work.kind === 'preparing' || !w.expected) return undefined
    return { task: w, workspace: w.work, digest: w.expected }
  }
  inspectOutstandingDependentReaderJob(
    t: Task,
    j: Job,
  ): { ok: true } | { ok: false; reason: string } {
    if (j.workspace?.writer || j.workspace?.kind !== 'reader' || t.spec.resume || !t.node.deps.length)
      return { ok: true }
    const exp = this.expectedWriterForDependentReaderInTx(t)
    if (!exp) return { ok: true }
    if (
      !j.expectedWriter ||
      !j.depSnapshots ||
      j.expectedWriter.digest !== exp.digest ||
      stable(j.expectedWriter.workspace) !== stable(exp.workspace)
    ) {
      return {
        ok: false,
        reason:
          'MISSING_WRITER_BINDING: re-admitting dependent reader to bind verified writer checkpoint',
      }
    }
    return { ok: true }
  }
  requeueUnstartedDependentReader(j: Job, reason: string): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (!active(t)) return false
      const outbox = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      if (!outbox || !this.isAttemptProvenUnstarted(j.attempt, outbox.state, outbox.job)) {
        return false
      }
      this.requeueUnstartedAttemptsInTx(t, [j.attempt], reason, 'missing_writer_binding')
      return true
    })
  }
  // R32 P1-01 & R33 P1-01/P2-06: Refund and requeue a proven-unstarted attempt whose host retired
  // or entered draining before claiming/submitting this lane.
  // - Siblings orphaned by a cancelled starting seed OR unsubmitted lanes on a draining host get a
  //   free refund/requeue (`opts.free === true`) without consuming tries or triggering cost_review.
  // - Repeated pre-claim host exits on a host's own seed (`opts.free !== true`) are bounded by
  //   `preClaimRetries <= max(3, maxAttempts)` with exponential backoff (`preClaimNotBefore`) so
  //   a persistently crashing supervisor fails cleanly instead of looping infinitely!
  requeueUnstartedAttempt(
    j: Job,
    reason: string,
    cfg?: Config,
    opts?: { free?: boolean; unsubmittedOnDraining?: boolean },
  ): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (!active(t)) return false
      const outbox = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      if (
        !outbox ||
        !this.isAttemptProvenUnstarted(
          j.attempt,
          outbox.state,
          outbox.job,
          Boolean(opts?.unsubmittedOnDraining),
        )
      ) {
        return false
      }
      const winJob = this.consumeClosingWindowJobInTx(j)
      if (!opts?.free && t.phase !== 'cancelling') {
        const nextPreClaim = (t.preClaimRetries ?? 0) + 1
        const maxPreClaim = Math.max(3, cfg?.maxAttempts ?? 3)
        t.preClaimRetries = nextPreClaim
        if (nextPreClaim > maxPreClaim) {
          const now = Date.now()
          const failReason = 'PRE_CLAIM_HOST_EXIT_LIMIT: ' + reason
          this.closeAndRefundUnstartedAttemptInTx(
            j.attempt,
            'host_unstarted',
            failReason,
            now,
            winJob,
            cfg,
          )
          this.exec('DELETE FROM leases WHERE holder=?', t.id)
          this.restoreRoutingStateFromHistoryInTx(t, [j.attempt])
          t.preClaimNotBefore = undefined
          this.persist(t, 'failed', failReason)
          return true
        }
        t.preClaimNotBefore = Date.now() + Math.min(15000, 250 * 2 ** (nextPreClaim - 1))
      }
      this.requeueUnstartedAttemptsInTx(t, [j.attempt], reason, 'host_unstarted', winJob, cfg)
      return true
    })
  }
  // R40 P1-02: Transactional pre-launch cancellation/revocation guard ensuring draining-host or
  // revoked cancellation NEVER refunds an attempt once durable launch evidence (`sent`/`cgroup`/
  // `claimed`) exists!
  cancelProvenUnstartedAttempt(
    j: Job,
    reason: string,
    cfg?: Config,
    allowDraining = false,
  ): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (!active(t)) return false
      const outbox = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      if (
        !outbox ||
        !this.isAttemptProvenUnstarted(j.attempt, outbox.state, outbox.job, allowDraining)
      ) {
        return false
      }
      const winJob = this.consumeClosingWindowJobInTx(j)
      const isCancelling = t.phase === 'cancelling'
      this.closeAndRefundUnstartedAttemptInTx(
        j.attempt,
        isCancelling ? 'cancelled' : 'prepare_failed',
        isCancelling ? 'Cancelled' : reason,
        Date.now(),
        winJob,
        cfg,
      )
      this.release(t)
      this.persist(t, isCancelling ? 'cancelled' : 'failed', isCancelling ? 'Cancelled' : reason)
      return true
    })
  }
  requeueMismatchedResumeAttempt(j: Job, reason: string): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (!active(t)) return false
      const outbox = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      if (!outbox || !this.isAttemptProvenUnstarted(j.attempt, outbox.state, outbox.job)) {
        return false
      }
      this.requeueUnstartedAttemptsInTx(t, [j.attempt], reason)
      return true
    })
  }
  private isResumeEligibleTask(t: Task, writerOverride?: boolean): boolean {
    const isWriter = writerOverride ?? Boolean(t.work?.writer)
    return Boolean(
      t.spec.workflow === 'single' &&
        t.spec.access === 'ro' &&
        t.node.access === 'ro' &&
        !t.parent &&
        !isWriter,
    )
  }
  private resolveLegacyResumeSnapshotInTx(
    t: Task,
  ):
    | {
        ok: true
        snap: {
          resumeFrom: string
          resumeSession: string
          resumeSource: string
          resumeUsage?: Record<string, number>
        }
      }
    | { ok: false; reason: string } {
    // 1. Authoritative dispatch evidence: recover immutable binding from this task's earliest
    //    `dispatch_outbox.job` record (immune to later revisions of the prior task!).
    const outboxRow = this.row(
      `SELECT o.job
       FROM dispatch_outbox o
       JOIN attempts a ON o.attempt_id = a.id
       WHERE a.task = ? AND o.job IS NOT NULL
       ORDER BY a.n ASC, a.rowid ASC
       LIMIT 1`,
      t.id,
    ) as { job: string } | undefined
    if (outboxRow) {
      let prevJob: any
      try {
        prevJob = JSON.parse(outboxRow.job)
      } catch {
        return {
          ok: false,
          reason: 'AMBIGUOUS_LEGACY_RESUME: malformed historical dispatch record',
        }
      }
      if (
        typeof prevJob?.resumeFrom === 'string' &&
        prevJob.resumeFrom &&
        typeof prevJob?.session === 'string' &&
        prevJob.session &&
        typeof prevJob?.source === 'string' &&
        prevJob.source
      ) {
        return {
          ok: true,
          snap: {
            resumeFrom: prevJob.resumeFrom,
            resumeSession: prevJob.session,
            resumeSource: prevJob.source,
            ...(prevJob.previousUsage ? { resumeUsage: prevJob.previousUsage } : {}),
          },
        }
      }
      return {
        ok: false,
        reason: 'AMBIGUOUS_LEGACY_RESUME: historical dispatch record lacks immutable resume binding',
      }
    }
    // 2. Never-dispatched legacy task: ONLY bind to `prior` if `prior` has exactly one completed
    //    attempt with zero subsequent attempts/revisions (100% unambiguous!).
    if (!t.spec.resume) {
      return { ok: false, reason: 'AMBIGUOUS_LEGACY_RESUME: missing resume target' }
    }
    const priorRow = this.row('SELECT data FROM tasks WHERE id=?', t.spec.resume)
    if (!priorRow) {
      return { ok: false, reason: 'AMBIGUOUS_LEGACY_RESUME: prior task missing' }
    }
    let prior: Task
    try {
      prior = this.decode(priorRow)
    } catch {
      return { ok: false, reason: 'AMBIGUOUS_LEGACY_RESUME: unreadable prior task' }
    }
    const completed = this.rows(
      "SELECT id, rowid FROM attempts WHERE task=? AND outcome='completed' ORDER BY n ASC, rowid ASC",
      prior.id,
    ) as { id: string; rowid: number }[]
    const hasLater =
      completed.length === 1
        ? Boolean(
            this.row(
              'SELECT 1 FROM attempts WHERE task=? AND rowid>? LIMIT 1',
              prior.id,
              completed[0].rowid,
            ),
          )
        : true
    if (
      completed.length === 1 &&
      !hasLater &&
      good(prior) &&
      prior.ref === completed[0].id &&
      prior.session &&
      !prior.work?.writer
    ) {
      let priorJob: Job
      try {
        priorJob = this.job(prior.ref)
      } catch {
        return {
          ok: false,
          reason: 'AMBIGUOUS_LEGACY_RESUME: prior dispatch record unavailable',
        }
      }
      const resumeSource = prior.prev ?? priorJob.source
      if (resumeSource) {
        return {
          ok: true,
          snap: {
            resumeFrom: prior.ref,
            resumeSession: prior.session,
            resumeSource,
            ...(prior.usage && prior.usageReliable !== false ? { resumeUsage: prior.usage } : {}),
          },
        }
      }
    }
    return {
      ok: false,
      reason:
        'AMBIGUOUS_LEGACY_RESUME: prior task was revised or lacks unambiguous resume binding',
    }
  }
  private decodeWithSpec(row: any, spec?: Submit): Task {
    const t = JSON.parse(row.data)
    t.spec = spec ?? JSON.parse(this.row('SELECT spec FROM run_specs WHERE run=?', t.run).spec)
    normalizeLegacyReaderWorkspace(t.work)
    return t
  }
  private decode(row: any): Task {
    return this.decodeWithSpec(row)
  }
  private taskWithSpec(tId: string, specCache: Map<string, Submit>): Task {
    const row = this.row('SELECT run, data FROM tasks WHERE id=?', tId)
    check(row, 'Unknown task')
    let spec = specCache.get(row.run)
    if (!spec) {
      spec = JSON.parse(this.row('SELECT spec FROM run_specs WHERE run=?', row.run).spec)
      specCache.set(row.run, spec!)
    }
    return this.decodeWithSpec(row, spec)
  }
  tx<T>(f: () => T): T {
    if (this._txDepth === 0) {
      this.db.exec('BEGIN IMMEDIATE')
      this._txDepth = 1
      try {
        const result = f()
        this.db.exec('COMMIT')
        return result
      } catch (e) {
        try {
          this.db.exec('ROLLBACK')
        } catch {}
        this._pendingRoVersion++
        this._pendingRwVersion++
        this._syncedDbRoVer = -1
        this._syncedDbRwVer = -1
        this._pendingClassCache = {}
        this._pendingDelta = {}
        this._hasPendingWorkCache = undefined
        throw e
      } finally {
        this._txDepth = 0
      }
    }
    const sp = `omen_sp_${this._txDepth}`
    this.db.exec(`SAVEPOINT ${sp}`)
    this._txDepth++
    try {
      const result = f()
      this.db.exec(`RELEASE SAVEPOINT ${sp}`)
      return result
    } catch (e) {
      try {
        this.db.exec(`ROLLBACK TO SAVEPOINT ${sp}`)
        this.db.exec(`RELEASE SAVEPOINT ${sp}`)
      } catch {}
      this._pendingRoVersion++
      this._pendingRwVersion++
      this._syncedDbRoVer = -1
      this._syncedDbRwVer = -1
      this._pendingClassCache = {}
      this._pendingDelta = {}
      throw e
    } finally {
      this._txDepth--
    }
  }
  row(sql: string, ...args: (number | string | null)[]): any {
    return this.statement(sql).get(...args)
  }
  rows(sql: string, ...args: (number | string | null)[]): any[] {
    return this.statement(sql).all(...args)
  }
  exec(sql: string, ...args: (number | string | null)[]) {
    const res = this.statement(sql).run(...args)
    if (/^\s*(?:INSERT|UPDATE|DELETE|REPLACE)\b/i.test(sql)) {
      if (/\b(?:tasks|runs|run_specs|run_callers)\b/i.test(sql)) {
        this._pendingRoVersion++
        this._pendingRwVersion++
        this._pendingDelta = {}
      }
    }
    return res
  }
  private readDbPendingVersions(): { ro: number; rw: number } {
    let ro = 0
    let rw = 0
    for (const r of this.rows('SELECT cls, ver FROM pending_versions') as {
      cls: string
      ver: number
    }[]) {
      if (r.cls === 'rw') rw = Number(r.ver)
      else if (r.cls === 'ro') ro = Number(r.ver)
    }
    return { ro, rw }
  }
  // Check PRAGMA data_version in O(1); only when another SQLite connection committed do we
  // inspect the 2-row `pending_versions` table so unrelated external writes (e.g. Git writer
  // snapshot worker committing `cas_objects`/`cas_pending`) NEVER invalidate 10k pending readers!
  private syncExternalPendingVersions() {
    const dv = Number(this.row('PRAGMA data_version')?.data_version ?? 0)
    if (dv === this._lastSeenDataVersion) return
    const { ro, rw } = this.readDbPendingVersions()
    if (this._lastSeenDataVersion !== -1) {
      if (ro !== this._syncedDbRoVer) {
        this._pendingRoVersion++
        this._pendingClassCache.ro = undefined
        this._pendingDelta.ro = undefined
      }
      if (rw !== this._syncedDbRwVer) {
        this._pendingRwVersion++
        this._pendingClassCache.rw = undefined
        this._pendingDelta.rw = undefined
      }
    }
    this._syncedDbRoVer = ro
    this._syncedDbRwVer = rw
    this._lastSeenDataVersion = dv
  }
  consumePendingDelta(
    cls: 'ro' | 'rw',
    fromVerStr: string,
  ): { toVer: string; added: FairPendingItem[]; removed: string[] } | undefined {
    this.syncExternalPendingVersions()
    const d = this._pendingDelta[cls]
    const curVer = cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion
    const syncedDbVer = cls === 'ro' ? this._syncedDbRoVer : this._syncedDbRwVer
    if (!d || String(d.fromVer) !== fromVerStr || d.toVer !== curVer || d.dbVer !== syncedDbVer) {
      return undefined
    }
    this._pendingDelta[cls] = undefined
    return { toVer: String(d.toVer), added: d.added, removed: d.removed }
  }
  pendingCacheKey(): string {
    this.syncExternalPendingVersions()
    return `${this._pendingRoVersion}:${this._pendingRwVersion}`
  }
  pendingClassCacheKey(cls: 'ro' | 'rw'): string {
    this.syncExternalPendingVersions()
    return `${cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion}`
  }
  lastAdmitFastPatched(): {
    ro?: string
    rw?: string
    roFrom?: string
    rwFrom?: string
    roRemoved?: string[]
    rwRemoved?: string[]
  } {
    return this._lastAdmitFastPatched
  }
  // Update a non-pending task already in 'preparing'/'running'/'cancelling' without invalidating
  // pending backlog caches (transitioning preparing -> running cannot change queued/waiting sets).
  private persistNonPending(t: Task, phase: string, reason?: string) {
    if (t.phase === 'queued' || t.phase === 'waiting' || finished.includes(phase)) {
      this.persist(t, phase, reason)
      return
    }
    t.phase = phase
    t.reason = reason
    this.statement(
      'INSERT INTO tasks VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET phase=excluded.phase,data=excluded.data',
    ).run(t.id, t.run, t.node.id, phase, JSON.stringify({ ...t, spec: undefined }))
    this.statement('INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)').run(
      t.run,
      t.id,
      phase,
      reason ?? '',
      Date.now(),
    )
  }
  // Persist a task transition with class-scoped pending cache invalidation when transitioning
  // queued/waiting -> preparing/running (which never unblocks dependencies of the sibling class!).
  private persistClassScoped(t: Task, phase: string, reason?: string) {
    const isAdmitTransition =
      (phase === 'preparing' || phase === 'running') &&
      (t.phase === 'queued' || t.phase === 'waiting')
    if (!isAdmitTransition) {
      this.persist(t, phase, reason)
      return
    }
    t.phase = phase
    t.reason = reason
    this.statement(
      'INSERT INTO tasks VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET phase=excluded.phase,data=excluded.data',
    ).run(t.id, t.run, t.node.id, phase, JSON.stringify({ ...t, spec: undefined }))
    this.statement('INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)').run(
      t.run,
      t.id,
      phase,
      reason ?? '',
      Date.now(),
    )
    if (t.node.access === 'rw') this._pendingRwVersion++
    else this._pendingRoVersion++
  }
  // Transition an already-pending ('queued') task to 'waiting' without invalidating the
  // decoded pending-backlog cache (its membership & fair-order keys are unchanged).
  // Re-verifies live DB phase inside BEGIN IMMEDIATE so a stale cached snapshot can NEVER
  // resurrect an externally cancelled, admitted, failed, or blocked task!
  markPendingWaiting(t: Task, reason: string): boolean {
    if (t.phase !== 'queued') return false
    return this.tx(() => {
      this.syncExternalPendingVersions()
      const live = this.row('SELECT phase, data FROM tasks WHERE id=?', t.id) as
        | { phase: string; data: string }
        | undefined
      const liveParsed: Task | undefined = live ? JSON.parse(live.data) : undefined
      if (!live || !liveParsed || live.phase !== 'queued' || liveParsed.epoch !== t.epoch) {
        if (t.node.access === 'rw') {
          this._pendingRwVersion++
          this._pendingDelta.rw = undefined
        } else {
          this._pendingRoVersion++
          this._pendingDelta.ro = undefined
        }
        return false
      }
      const next: Task = { ...liveParsed, phase: 'waiting', reason }
      const upd = this.statement(
        "UPDATE tasks SET phase=?,data=? WHERE id=? AND phase='queued'",
      ).run('waiting', JSON.stringify({ ...next, spec: undefined }), t.id)
      if (!upd.changes) return false
      t.phase = 'waiting'
      t.reason = reason
      this.statement('INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)').run(
        t.run,
        t.id,
        'waiting',
        reason,
        Date.now(),
      )
      // Keep our tracked DB pending_versions AND any matching outstanding pending delta in sync
      // with our own `queued -> waiting` update so mixed budget-block + cooldown + admission
      // batches preserve the incremental removal delta chain!
      const vers = this.readDbPendingVersions()
      if (t.node.access === 'rw') {
        const prevDbVer = this._syncedDbRwVer
        this._syncedDbRwVer = vers.rw
        if (this._pendingClassCache.rw) this._pendingClassCache.rw.dbVersion = vers.rw
        if (this._pendingDelta.rw && this._pendingDelta.rw.dbVer === prevDbVer) {
          this._pendingDelta.rw.dbVer = vers.rw
        }
      } else {
        const prevDbVer = this._syncedDbRoVer
        this._syncedDbRoVer = vers.ro
        if (this._pendingClassCache.ro) this._pendingClassCache.ro.dbVersion = vers.ro
        if (this._pendingDelta.ro && this._pendingDelta.ro.dbVer === prevDbVer) {
          this._pendingDelta.ro.dbVer = vers.ro
        }
      }
      return true
    })
  }
  // Atomically block a pending task ONLY if its live DB phase is still 'queued' or 'waiting',
  // so a stale pending snapshot can NEVER overwrite an externally cancelled, admitted, or
  // completed task (e.g. when a repo grant is removed or route/prepare fails concurrently)!
  // - Duplicate in-tick calls on already-removed tasks preserve valid pending caches & deltas.
  // - Uses scalar `task_dep_counts` to defer `coordinator_review` propagation while `unfinished > 0`,
  //   avoiding Θ(V²) full-run decodes when bulk-blocking 100-worker plans!
  // - Incrementally removes blocked tasks from hot pending-class caches and emits removal deltas.
  markPendingBlocked(t: Task, reason: string, recheckBudget?: Router): boolean {
    return this.tx(() => {
      this.syncExternalPendingVersions()
      const live = this.row('SELECT phase, data FROM tasks WHERE id=?', t.id) as
        | { phase: string; data: string }
        | undefined
      const liveParsed: Task | undefined = live ? JSON.parse(live.data) : undefined
      if (
        !live ||
        !liveParsed ||
        (live.phase !== 'queued' && live.phase !== 'waiting') ||
        liveParsed.epoch !== t.epoch
      ) {
        const cls: 'ro' | 'rw' = t.node.access === 'rw' ? 'rw' : 'ro'
        const c = this._pendingClassCache[cls]
        // Only invalidate if this task is still present in our cache or its generation changed
        // (stale snapshot); an already-removed task blocked earlier in the same tick is an
        // idempotent no-op!
        const epochChanged = Boolean(liveParsed && liveParsed.epoch !== t.epoch)
        if (!c || c.itemsById.has(t.id) || epochChanged) {
          if (cls === 'rw') this._pendingRwVersion++
          else this._pendingRoVersion++
          this._pendingDelta[cls] = undefined
        }
        return false
      }
      const next: Task = { ...liveParsed, spec: t.spec }
      if (recheckBudget) {
        let r
        try {
          r = this.candidates(next, recheckBudget)
        } catch {
          return false
        }
        if (
          r.allKeys.length === 0 ||
          this.hasAnyRouteWithinBudget(next, recheckBudget, r.allKeys, false)
        ) {
          return false
        }
      }
      const cls: 'ro' | 'rw' = next.node.access === 'rw' ? 'rw' : 'ro'
      const prevVers = { ro: this._pendingRoVersion, rw: this._pendingRwVersion }
      const dbVersBefore = this.readDbPendingVersions()
      const savedDelta = { ro: this._pendingDelta.ro, rw: this._pendingDelta.rw }
      const selfCache = this._pendingClassCache[cls]
      const selfHot = Boolean(
        selfCache && selfCache.version === prevVers[cls] && selfCache.dbVersion === dbVersBefore[cls],
      )
      this.persist(next, 'blocked', reason, true)
      const needsProp = this.needsImmediateBlockPropagationInTx(next)
      if (!needsProp) {
        const dbVersAfter = this.readDbPendingVersions()
        if (selfHot && selfCache) {
          const removed: string[] = []
          if (selfCache.itemsById.delete(next.id)) removed.push(next.id)
          const curVer = cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion
          this._pendingDelta[cls] = savedDelta[cls]
          this.appendPendingDelta(cls, prevVers[cls], curVer, dbVersAfter[cls], [], removed)
        }
        // Keep sibling class `dbVersion` synchronized if `pending_ver_tasks_upd` bumped it solely
        // because an unfinished `coordinator_review` depends on this blocked task!
        const sibCls: 'ro' | 'rw' = cls === 'ro' ? 'rw' : 'ro'
        const sibCache = this._pendingClassCache[sibCls]
        if (
          sibCache &&
          sibCache.version === prevVers[sibCls] &&
          sibCache.dbVersion === dbVersBefore[sibCls] &&
          dbVersAfter[sibCls] !== dbVersBefore[sibCls]
        ) {
          sibCache.dbVersion = dbVersAfter[sibCls]
          if (sibCls === 'ro') this._syncedDbRoVer = dbVersAfter.ro
          else this._syncedDbRwVer = dbVersAfter.rw
          const sibDelta = this._pendingDelta[sibCls]
          if (sibDelta && sibDelta.dbVer === dbVersBefore[sibCls]) {
            sibDelta.dbVer = dbVersAfter[sibCls]
          }
        }
      } else {
        const prop = this.propagateBlockedFromSeedsInTx(t.run, [next.node.id], t.spec)
        const dbVersAfter = this.readDbPendingVersions()
        const callerRow = this.row(
          `SELECT r.created AS run_created, rc.session, rc.via, rc.client, rc.conversation_id,
                  rc.pane_id, rc.caller_ppid, rc.caller_cwd, rc.remote
           FROM runs r LEFT JOIN run_callers rc ON rc.run=r.id
           WHERE r.id=? AND r.paused=0`,
          t.run,
        )
        for (const cCls of ['ro', 'rw'] as const) {
          const c = this._pendingClassCache[cCls]
          if (!c) continue
          if (c.dbVersion !== dbVersBefore[cCls] || c.version !== prevVers[cCls]) {
            this._pendingClassCache[cCls] = undefined
            this._pendingDelta[cCls] = undefined
            continue
          }
          const rem: string[] = []
          const add: FairPendingItem[] = []
          if (cCls === cls && c.itemsById.delete(next.id)) rem.push(next.id)
          for (const bt of prop.blocked) {
            const bCls: 'ro' | 'rw' = bt.node.access === 'rw' ? 'rw' : 'ro'
            if (bCls === cCls && c.itemsById.delete(bt.id)) rem.push(bt.id)
          }
          if (prop.readyReview && callerRow) {
            const rCls: 'ro' | 'rw' = prop.readyReview.node.access === 'rw' ? 'rw' : 'ro'
            if (rCls === cCls) {
              const item: FairPendingItem = {
                task: prop.readyReview,
                access: rCls,
                callerKey: this.fairCallerKeyFromRow(callerRow),
                runKey: prop.readyReview.run,
                waitingSince: Number(
                  prop.readyReview.createdAt ?? callerRow.run_created ?? Date.now(),
                ),
              }
              if (!c.itemsById.has(prop.readyReview.id)) add.push(item)
              c.itemsById.set(prop.readyReview.id, item)
            }
          }
          const curVer = cCls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion
          this._pendingDelta[cCls] = savedDelta[cCls]
          if (
            curVer === prevVers[cCls] &&
            dbVersAfter[cCls] === dbVersBefore[cCls] &&
            add.length === 0 &&
            rem.length === 0
          ) {
            continue
          }
          this.appendPendingDelta(cCls, prevVers[cCls], curVer, dbVersAfter[cCls], add, rem)
        }
      }
      t.phase = 'blocked'
      t.reason = reason
      return true
    })
  }
  // R25 P2-05: Indexed reverse-edge BFS propagation starting ONLY from `seedNodeNames` inside an
  // enclosing transaction: visits ONLY affected descendants (O(|affected| + out-degree), NEVER
  // calling `this.all(runId)` on unrelated disjoint dependency pairs!), and evaluates
  // `coordinator_review` AT MOST ONCE ONLY when its scalar `task_dep_counts.unfinished === 0`!
  private propagateBlockedFromSeedsInTx(
    runId: string,
    seedNodeNames: string[],
    spec?: Submit,
  ): { blocked: Task[]; readyReview?: Task } {
    const runSpec: Submit =
      spec ?? JSON.parse(this.row('SELECT spec FROM run_specs WHERE run=?', runId).spec)
    const queue: string[] = [...seedNodeNames]
    const visited = new Set<string>(seedNodeNames)
    const blocked: Task[] = []
    let touchedReviewId: string | undefined
    let bumpRo = false
    let bumpRw = false
    for (let qHead = 0; qHead < queue.length; qHead++) {
      const depName = queue[qHead]
      const children = this.rows(
        `SELECT t.id, t.run, t.name,
                CASE WHEN ? = 1 AND t.name = ? THEN NULL ELSE t.data END AS data
         FROM task_deps td
         JOIN tasks t ON t.id = td.task_id
         WHERE td.run=? AND td.dep=? AND t.phase IN ('queued','waiting')`,
        runSpec.workflow === 'plan' ? 1 : 0,
        reviewId,
        runId,
        depName,
      ) as { id: string; run: string; name: string; data: string | null }[]
      for (const row of children) {
        if (runSpec.workflow === 'plan' && row.name === reviewId) {
          touchedReviewId = row.id
          continue
        }
        if (visited.has(row.name) || !row.data) continue
        visited.add(row.name)
        const child = this.decodeWithSpec(row, runSpec)
        this.persist(child, 'blocked', 'Dependency failed', true)
        blocked.push(child)
        queue.push(child.node.id)
      }
    }
    let readyReview: Task | undefined
    if (touchedReviewId) {
      const revCounts = this.row(
        'SELECT unfinished, not_good FROM task_dep_counts WHERE task_id=?',
        touchedReviewId,
      ) as { unfinished: number; not_good: number } | undefined
      if (revCounts && Number(revCounts.unfinished) === 0) {
        const revRow = this.row(
          "SELECT id, run, data FROM tasks WHERE id=? AND phase IN ('queued','waiting')",
          touchedReviewId,
        ) as { id: string; run: string; data: string } | undefined
        if (revRow) {
          const revTask = this.decodeWithSpec(revRow, runSpec)
          const deps = this.depTasks(runId, revTask.node.deps, { spec: runSpec })
          if (
            deps.length === revTask.node.deps.length &&
            deps.every((d) => finished.includes(d.phase))
          ) {
            if (
              deps.some(
                (d) =>
                  !good(d) &&
                  !(d.phase === 'failed' && d.reason === 'task') &&
                  d.reason !== 'Dependency failed',
              )
            ) {
              this.persist(revTask, 'blocked', 'Worker needs operator review', true)
              blocked.push(revTask)
            } else {
              readyReview = revTask
              if (revTask.node.access === 'rw') bumpRw = true
              else bumpRo = true
            }
          }
        }
      }
    }
    if (bumpRo) {
      this._pendingRoVersion++
      this._pendingDelta.ro = undefined
    }
    if (bumpRw) {
      this._pendingRwVersion++
      this._pendingDelta.rw = undefined
    }
    return { blocked, readyReview }
  }
  // Scalar O(out-degree(t)) check via `task_dep_counts` whether blocking `t` requires immediate
  // graph propagation (skips `coordinator_review` while `unfinished > 0`, eliminating Θ(V²) full
  // run decodes when bulk-blocking 100-worker plans!).
  private needsImmediateBlockPropagationInTx(t: Task): boolean {
    const deps = this.rows(
      `SELECT t.name, coalesce(tdc.unfinished, 0) AS unfinished
       FROM task_deps td
       JOIN tasks t ON t.id = td.task_id
       LEFT JOIN task_dep_counts tdc ON tdc.task_id = t.id
       WHERE td.run=? AND td.dep=? AND t.phase IN ('queued','waiting')`,
      t.run,
      t.node.id,
    ) as { name: string; unfinished: number }[]
    for (const d of deps) {
      if (t.spec.workflow === 'plan' && d.name === reviewId) {
        if (Number(d.unfinished) === 0) return true
      } else {
        return true
      }
    }
    return false
  }
  onEvent?: (run: string) => void
  event(t: Task, kind = t.phase, detail = '') {
    this.exec(
      'INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)',
      t.run,
      t.id,
      kind,
      detail,
      Date.now(),
    )
    this.onEvent?.(t.run)
  }
  // O(log E) indexed check via `task_deps(run, dep, access)` whether any pending task of class
  // `cls` in `runId` directly depends on `depNodeName`.
  private hasPendingDependentInRun(runId: string, depNodeName: string, cls: 'ro' | 'rw'): boolean {
    return Boolean(
      this.row(
        `SELECT 1 FROM task_deps td
         JOIN tasks p ON p.id = td.task_id
         WHERE td.run=? AND td.dep=? AND td.access=?
           AND p.phase IN ('queued','waiting')
         LIMIT 1`,
        runId,
        depNodeName,
        cls,
      ),
    )
  }
  private fairCallerKeyFromRow(row: any): string {
    const locality = row.remote ? 'remote' : 'local'
    if (typeof row.conversation_id === 'string' && row.conversation_id) {
      return `conv:${locality}:${row.client ?? ''}:${row.conversation_id}`
    }
    if (typeof row.pane_id === 'string' && row.pane_id) {
      return `pane:${locality}:${row.pane_id}`
    }
    if (typeof row.caller_ppid === 'number' && row.caller_ppid > 0) {
      return `ppid:${locality}:${row.caller_ppid}:${row.caller_cwd ?? ''}`
    }
    if (typeof row.session === 'string' && row.session) {
      return `sess:${locality}:${row.session}`
    }
    if (typeof row.caller_cwd === 'string' && row.caller_cwd) {
      return `cwd:${locality}:${row.client ?? row.via ?? ''}:${row.caller_cwd}`
    }
    return `legacy:${locality}:${row.via ?? 'unknown'}:${row.client ?? ''}`
  }
  private appendPendingDelta(
    depCls: 'ro' | 'rw',
    prevVer: number,
    curVer: number,
    dbVerAfter: number,
    added: FairPendingItem[],
    removed: string[],
  ) {
    const cached = this._pendingClassCache[depCls]
    if (!cached) {
      this._pendingDelta[depCls] = undefined
      return
    }
    cached.version = curVer
    cached.dbVersion = dbVerAfter
    if (depCls === 'ro') this._syncedDbRoVer = dbVerAfter
    else this._syncedDbRwVer = dbVerAfter
    const deltaCap = Math.max(1024, Math.floor(cached.itemsById.size / 2))
    const prevDelta = this._pendingDelta[depCls]
    if (prevDelta && prevDelta.toVer === prevVer) {
      prevDelta.added.push(...added)
      prevDelta.removed.push(...removed)
      prevDelta.toVer = curVer
      prevDelta.dbVer = dbVerAfter
      if (prevDelta.added.length + prevDelta.removed.length > deltaCap) {
        this._pendingDelta[depCls] = undefined
      }
    } else if (added.length + removed.length <= deltaCap) {
      this._pendingDelta[depCls] = {
        fromVer: prevVer,
        toVer: curVer,
        dbVer: dbVerAfter,
        added,
        removed,
      }
    } else {
      this._pendingDelta[depCls] = undefined
    }
  }
  // O(out-degree(t)) incremental readiness & failure-propagation patch using materialized
  // `task_dep_counts` (`unfinished`, `not_good`):
  // - Selects ONLY lightweight scalar columns (`id`, `run`, `name`, `dep_access`, `unfinished`,
  //   `not_good`) first and defers fetching/decoding `t.data` JSON until a child actually becomes
  //   ready or needs review evaluation (eliminates Θ(N²) review JSON transfer & parsing across
  //   256-worker plans!).
  // - Failed independent DAG roots run `propagateBlockedDepsDetailed(t.run)` ONLY on the affected
  //   run and emit `removed`/`added` deltas instead of invalidating unrelated pending backlogs!
  private tryPatchDependentPendingCache(
    t: Task,
    depClasses: ('ro' | 'rw')[],
    dbVersBefore: { ro: number; rw: number },
    prevVers: { ro: number; rw: number },
  ) {
    const hotClasses = depClasses.filter((cls) => {
      const c = this._pendingClassCache[cls]
      return Boolean(c && c.dbVersion === dbVersBefore[cls] && c.version === prevVers[cls])
    })
    for (const cls of depClasses) {
      if (!hotClasses.includes(cls)) this._pendingDelta[cls] = undefined
    }
    if (!hotClasses.length) return

    const rows = this.rows(
      `SELECT t.id, t.run, t.name,
              td.access AS dep_access,
              coalesce(tdc.unfinished, 0) AS unfinished,
              coalesce(tdc.not_good, 0) AS not_good
       FROM task_deps td
       JOIN tasks t ON t.id = td.task_id
       JOIN runs r ON r.id = t.run
       LEFT JOIN task_dep_counts tdc ON tdc.task_id = t.id
       WHERE td.run=? AND td.dep=?
         AND t.phase IN ('queued','waiting') AND r.paused=0`,
      t.run,
      t.node.id,
    ) as {
      id: string
      run: string
      name: string
      dep_access: string
      unfinished: number
      not_good: number
    }[]

    const addedByCls: Record<'ro' | 'rw', FairPendingItem[]> = { ro: [], rw: [] }
    const removedByCls: Record<'ro' | 'rw', string[]> = { ro: [], rw: [] }
    let needsPropagation = false
    let blockedReviewTask: Task | undefined
    const depCache = new Map<string, Task | null>()
    depCache.set(t.run + '\0' + t.node.id, t)
    const loadChildRow = (childId: string) =>
      this.row(
        `SELECT t.id, t.run, t.data, r.created AS run_created,
                rc.session, rc.via, rc.client, rc.conversation_id, rc.pane_id,
                rc.caller_ppid, rc.caller_cwd, rc.remote
         FROM tasks t
         JOIN runs r ON r.id = t.run
         LEFT JOIN run_callers rc ON rc.run = t.run
         WHERE t.id=?`,
        childId,
      )

    for (const row of rows) {
      const cls: 'ro' | 'rw' = row.dep_access === 'rw' ? 'rw' : 'ro'
      const isHot = hotClasses.includes(cls)
      const unfinished = Number(row.unfinished)
      const notGood = Number(row.not_good)
      const isPlanReview = t.spec.workflow === 'plan' && row.name === reviewId
      if (isPlanReview) {
        // O(1) fast skip while ANY of the 256 workers is still unfinished (ZERO t.data reads or JSON parses!).
        if (unfinished > 0) {
          if (isHot && this._pendingClassCache[cls]?.itemsById.delete(row.id)) {
            removedByCls[cls].push(row.id)
          }
          continue
        }
        if (notGood === 0 && !isHot) continue
        const fullRow = loadChildRow(row.id)
        if (!fullRow) continue
        const child = this.decodeWithSpec(fullRow, t.spec)
        if (notGood > 0) {
          // Only when ALL workers have finished AND at least one is not good do we inspect deps once:
          const deps = this.depTasks(t.run, child.node.deps, { spec: t.spec, cache: depCache })
          if (
            deps.some(
              (d) =>
                !good(d) &&
                !(d.phase === 'failed' && d.reason === 'task') &&
                d.reason !== 'Dependency failed',
            )
          ) {
            needsPropagation = true
            blockedReviewTask = child
            continue
          }
        }
        if (!isHot) continue
        const item: FairPendingItem = {
          task: child,
          access: cls,
          callerKey: this.fairCallerKeyFromRow(fullRow),
          runKey: child.run,
          waitingSince: Number(child.createdAt ?? fullRow.run_created ?? Date.now()),
        }
        if (!this._pendingClassCache[cls]!.itemsById.has(child.id)) addedByCls[cls].push(item)
        this._pendingClassCache[cls]!.itemsById.set(child.id, item)
        continue
      }
      // Normal task: `notGood - unfinished` is exact count of finished-and-not-good dependencies!
      if (notGood > unfinished) {
        needsPropagation = true
        continue
      }
      if (!isHot) continue
      if (notGood === 0) {
        const fullRow = loadChildRow(row.id)
        if (!fullRow) continue
        const child = this.decodeWithSpec(fullRow, t.spec)
        const item: FairPendingItem = {
          task: child,
          access: cls,
          callerKey: this.fairCallerKeyFromRow(fullRow),
          runKey: child.run,
          waitingSince: Number(child.createdAt ?? fullRow.run_created ?? Date.now()),
        }
        if (!this._pendingClassCache[cls]!.itemsById.has(child.id)) addedByCls[cls].push(item)
        this._pendingClassCache[cls]!.itemsById.set(child.id, item)
      } else if (this._pendingClassCache[cls]!.itemsById.delete(row.id)) {
        removedByCls[cls].push(row.id)
      }
    }

    if (needsPropagation) {
      // Save existing unconsumed deltas before indexed reverse-edge propagation invokes inner
      // `persist(..., true)` calls (which clear `_pendingDelta`), so consecutive completions
      // chain cleanly into one contiguous incremental delta with ZERO `this.all(runId)` decodes!
      const savedDelta = { ro: this._pendingDelta.ro, rw: this._pendingDelta.rw }
      let prop: { blocked: Task[]; readyReview?: Task }
      if (!good(t)) {
        prop = this.propagateBlockedFromSeedsInTx(t.run, [t.node.id], t.spec)
      } else if (blockedReviewTask) {
        this.persist(blockedReviewTask, 'blocked', 'Worker needs operator review', true)
        prop = { blocked: [blockedReviewTask] }
      } else {
        prop = this.propagateBlockedDepsDetailed(t.run)
      }
      const dbVersAfter = this.readDbPendingVersions()
      const callerRow = this.row(
        `SELECT r.created AS run_created, rc.session, rc.via, rc.client, rc.conversation_id,
                rc.pane_id, rc.caller_ppid, rc.caller_cwd, rc.remote
         FROM runs r LEFT JOIN run_callers rc ON rc.run=r.id
         WHERE r.id=? AND r.paused=0`,
        t.run,
      )
      for (const cls of ['ro', 'rw'] as const) {
        const c = this._pendingClassCache[cls]
        if (!c) continue
        if (c.dbVersion !== dbVersBefore[cls] || c.version !== prevVers[cls]) {
          this._pendingClassCache[cls] = undefined
          this._pendingDelta[cls] = undefined
          continue
        }
        const newlyAddedIds = new Set(addedByCls[cls].map((x) => x.task.id))
        const blockedIds = new Set<string>()
        const rem: string[] = [...removedByCls[cls]]
        const add: FairPendingItem[] = []
        for (const bt of prop.blocked) {
          const bCls: 'ro' | 'rw' = bt.node.access === 'rw' ? 'rw' : 'ro'
          if (bCls === cls) {
            blockedIds.add(bt.id)
            if (c.itemsById.delete(bt.id) && !newlyAddedIds.has(bt.id)) rem.push(bt.id)
          }
        }
        for (const item of addedByCls[cls]) {
          if (!blockedIds.has(item.task.id)) add.push(item)
        }
        if (prop.readyReview && callerRow) {
          const rCls: 'ro' | 'rw' = prop.readyReview.node.access === 'rw' ? 'rw' : 'ro'
          if (rCls === cls) {
            const item: FairPendingItem = {
              task: prop.readyReview,
              access: rCls,
              callerKey: this.fairCallerKeyFromRow(callerRow),
              runKey: prop.readyReview.run,
              waitingSince: Number(prop.readyReview.createdAt ?? callerRow.run_created ?? Date.now()),
            }
            if (!c.itemsById.has(prop.readyReview.id)) add.push(item)
            c.itemsById.set(prop.readyReview.id, item)
          }
        }
        const curVer = cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion
        this._pendingDelta[cls] = savedDelta[cls]
        if (
          curVer === prevVers[cls] &&
          dbVersAfter[cls] === dbVersBefore[cls] &&
          add.length === 0 &&
          rem.length === 0
        ) {
          continue
        }
        this.appendPendingDelta(cls, prevVers[cls], curVer, dbVersAfter[cls], add, rem)
      }
      return
    }

    const dbVersAfter = this.readDbPendingVersions()
    for (const cls of hotClasses) {
      const curVer = cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion
      this.appendPendingDelta(
        cls,
        prevVers[cls],
        curVer,
        dbVersAfter[cls],
        addedByCls[cls],
        removedByCls[cls],
      )
    }
  }
  private syncWriterReaderViewRefInTx(t: Task) {
    if (!t.work?.writer || t.work.kind === 'preparing') return
    const refKey = 'writer:' + t.id
    if (typeof t.expected === 'string' && !t.workspaceReleasedAt) {
      const vid = readerViewId({ workspace: t.work, digest: t.expected })
      this.statement('DELETE FROM reader_view_refs WHERE ref_key=? AND view_id!=?').run(refKey, vid)
      this.statement('INSERT OR IGNORE INTO reader_view_refs(view_id, ref_key) VALUES(?,?)').run(
        vid,
        refKey,
      )
    } else {
      this.statement('DELETE FROM reader_view_refs WHERE ref_key=?').run(refKey)
    }
  }
  persist(t: Task, phase = t.phase, reason?: string, skipRunDepCheck = false) {
    const prevPhase = t.phase
    const prevDbPhase = skipRunDepCheck
      ? undefined
      : (this.row('SELECT phase FROM tasks WHERE id=?', t.id) as { phase: string } | undefined)
          ?.phase
    const trackDeps =
      !skipRunDepCheck &&
      this._txDepth > 0 &&
      Boolean(this._pendingClassCache.ro || this._pendingClassCache.rw)
    const dbVersBefore = trackDeps ? this.readDbPendingVersions() : undefined
    t.phase = phase
    t.reason = reason
    this.statement(
      'INSERT INTO tasks VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET phase=excluded.phase,data=excluded.data',
    ).run(t.id, t.run, t.node.id, phase, JSON.stringify({ ...t, spec: undefined }))
    this.syncWriterReaderViewRefInTx(t)
    this.event(t, phase, reason)
    const selfPendingChanged =
      prevPhase === 'queued' ||
      prevPhase === 'waiting' ||
      prevDbPhase === 'queued' ||
      prevDbPhase === 'waiting' ||
      phase === 'queued' ||
      phase === 'waiting'
    const isRw = t.node.access === 'rw'
    const depRo = !skipRunDepCheck && this.hasPendingDependentInRun(t.run, t.node.id, 'ro')
    const depRw = !skipRunDepCheck && this.hasPendingDependentInRun(t.run, t.node.id, 'rw')
    const bumpRo = (selfPendingChanged && !isRw) || depRo
    const bumpRw = (selfPendingChanged && isRw) || depRw
    const prevRoVer = this._pendingRoVersion
    const prevRwVer = this._pendingRwVersion
    if (bumpRo) this._pendingRoVersion++
    if (bumpRw) this._pendingRwVersion++
    if (selfPendingChanged) {
      if (bumpRo) this._pendingDelta.ro = undefined
      if (bumpRw) this._pendingDelta.rw = undefined
    } else if (dbVersBefore && this._txDepth > 0 && (depRo || depRw)) {
      const depClasses: ('ro' | 'rw')[] = []
      if (depRo) depClasses.push('ro')
      if (depRw) depClasses.push('rw')
      this.tryPatchDependentPendingCache(t, depClasses, dbVersBefore, {
        ro: prevRoVer,
        rw: prevRwVer,
      })
    } else {
      if (depRo) this._pendingDelta.ro = undefined
      if (depRw) this._pendingDelta.rw = undefined
    }
  }
  setAttemptResumable(attempt: string, resumable: boolean) {
    this.tx(() => {
      const row = this.row('SELECT task FROM attempts WHERE id=?', attempt)
      if (!row) return
      const taskRow = this.row('SELECT phase, data FROM tasks WHERE id=?', row.task) as
        | { phase: string; data: string }
        | undefined
      if (!taskRow) return
      // Accept archive status while `running` (early host notice before `finish()` runs) as well
      // as `succeeded`/`accepted`, while NEVER overwriting cancelled/failed/blocked tasks!
      if (taskRow.phase !== 'running' && taskRow.phase !== 'succeeded' && taskRow.phase !== 'accepted')
        return
      const t: Task = JSON.parse(taskRow.data)
      if (t.ref !== attempt) return
      t.phase = taskRow.phase
      t.resumable = resumable
      t.archiveState = resumable ? 'ready' : 'failed'
      this.statement('UPDATE tasks SET data=? WHERE id=? AND phase=?').run(
        JSON.stringify(t),
        row.task,
        taskRow.phase,
      )
    })
  }
  failPendingArchives(hostId: string) {
    // R52 P2-09: Query ONLY tasks with `archiveState='pending'` via the partial expression index
    // `tasks_pending_archive_ref` instead of scanning every historical attempt on this host!
    this.tx(() => {
      const rows = this.rows(
        `SELECT ha.attempt, t.id AS task, t.phase, t.data
         FROM tasks t
         JOIN host_attempts ha ON ha.attempt = json_extract(t.data, '$.ref')
         WHERE json_valid(t.data) = 1
           AND json_extract(t.data, '$.archiveState') = 'pending'
           AND ha.host = ?`,
        hostId,
      ) as { attempt: string; task: string; phase: string; data: string }[]
      if (!rows.length) return
      for (const r of rows) {
        const t: Task = JSON.parse(r.data)
        if (t.ref !== r.attempt || t.archiveState !== 'pending') continue
        t.phase = r.phase
        // R53 P2-06 & R55 P2-13: Require a genuine regular file (`probeRegularFileExistsStrict`)
        // while propagating transient filesystem errors (`EIO`/`EMFILE`) to defer retirement!
        const ready = probeRegularFileExistsStrict(join(dir(r.attempt), 'native-session'))
        t.resumable = ready
        t.archiveState = ready ? 'ready' : 'failed'
        this.statement('UPDATE tasks SET data=? WHERE id=? AND phase=?').run(
          JSON.stringify(t),
          r.task,
          r.phase,
        )
      }
    })
  }
  activeWorkspaceReclaim(taskId: string): GcReclaimRow | undefined {
    return this.row(
      "SELECT * FROM gc_reclaims WHERE task=? AND state IN ('planned','quarantined','verified','deleting','deleted','restore_conflict','reconcile') ORDER BY created DESC LIMIT 1",
      taskId,
    ) as GcReclaimRow | undefined
  }
  markWorkspaceReleased(taskId: string) {
    this.tx(() => {
      const row = this.row('SELECT phase, data FROM tasks WHERE id=?', taskId) as
        | { phase: string; data: string }
        | undefined
      if (!row) return
      const t: Task = JSON.parse(row.data)
      t.phase = row.phase
      t.workspaceReleasedAt = Date.now()
      delete t.work
      delete t.expected
      delete t.verifiedDigest
      delete t.changes
      this.statement('UPDATE tasks SET data=? WHERE id=? AND phase=?').run(
        JSON.stringify(t),
        taskId,
        row.phase,
      )
      this.exec('DELETE FROM leases WHERE holder=?', taskId)
    })
  }
  markAttemptArtifactsCleanedInTx(attemptId: string) {
    const row = this.row('SELECT task FROM attempts WHERE id=?', attemptId)
    if (!row) return
    const taskRow = this.row('SELECT phase, data FROM tasks WHERE id=?', row.task) as
      | { phase: string; data: string }
      | undefined
    if (!taskRow) return
    const t: Task = JSON.parse(taskRow.data)
    if (t.ref !== attemptId) return
    if (t.resumable || t.archiveState === 'ready' || t.archiveState === 'pending') {
      t.phase = taskRow.phase
      t.resumable = false
      t.archiveState = 'failed'
      this.statement('UPDATE tasks SET data=? WHERE id=? AND phase=?').run(
        JSON.stringify(t),
        row.task,
        taskRow.phase,
      )
    }
  }
  markAttemptArtifactsCleaned(attemptId: string) {
    this.tx(() => {
      this.markAttemptArtifactsCleanedInTx(attemptId)
    })
  }
  buildSimulatedReservation(
    t: Task,
    repo: Repo,
    e: Endpoint,
    key: string,
    cfg: Config,
  ): SimulatedReservation {
    const acc = accountKey(repo, e)
    const probeGroups = new Set([acc, 'e:' + key, ...e.groups.map((g) => 'g:' + g)])
    const fundsDelta = new Map<string, number>()
    const addFund = (bucket: string, amount: number) => {
      if (amount > 0) fundsDelta.set(bucket, (fundsDelta.get(bucket) ?? 0) + amount)
    }
    addFund('day:' + today(), e.cost)
    addFund('run:' + t.run, e.cost)
    addFund('task:' + t.id, e.cost)
    if (e.pricing && cfg.money) {
      addFund('usd:day:' + today(), e.pricing.reserve)
      addFund('usd:run:' + t.run, e.pricing.reserve)
      addFund('usd:task:' + t.id, e.pricing.reserve)
      if (e.pricing.daily !== undefined) {
        addFund('usd:source:' + key + ':' + today(), e.pricing.reserve)
      }
    }
    return {
      endpointKey: key,
      ...(repo.network ? { accountWindowKey: acc, sourceWindowKey: acc + '/' + key } : {}),
      probeGroups,
      fundsDelta,
    }
  }
  // A cold resume restores an older archive that cannot report a pending cloud stop.
  // The task phase survives lease release. Check the reported and routed IDs as well
  // as the frozen resume binding, since cancellation may return only a local g_ ID.
  private geminiSessionInReconcile(session: string): boolean {
    return Boolean(
      this.row(
        `SELECT 1 FROM tasks t
         JOIN dispatch_outbox o ON o.attempt_id=json_extract(t.data, '$.ref')
         LEFT JOIN host_attempts h ON h.attempt=o.attempt_id
         JOIN run_specs s ON s.run=t.run
         WHERE t.phase='reconcile' AND json_extract(o.job, '$.endpoint.engine')='gemini'
           AND ? IN (
             json_extract(t.data, '$.session'), h.session, json_extract(o.job, '$.session'),
             coalesce(json_extract(t.data, '$.resumeSession'), json_extract(s.spec, '$.resumeSession'),
               (SELECT json_extract(p.data, '$.session') FROM tasks p
                WHERE p.id=json_extract(s.spec, '$.resume')))
           )
         LIMIT 1`,
        session,
      ),
    )
  }
  private isEndpointOpen(
    repo: Repo,
    e: Endpoint,
    key: string,
    cfg: Config,
    now: number,
    resumeSession?: string,
    simReserve?: SimulatedReservation,
  ): boolean {
    const epUsed =
      (this.row('SELECT used FROM slot_counts WHERE bucket=?', 'endpoint:' + key + ':')?.used ?? 0) +
      (simReserve?.endpointKey === key ? 1 : 0)
    if (epUsed >= e.limit) return false
    if (e.engine === 'gemini' && resumeSession && this.geminiSessionInReconcile(resumeSession))
      return false
    if (
      resumeSession &&
      (this.row(
        'SELECT used FROM slot_counts WHERE bucket=?',
        'session:' + key + ':' + resumeSession + ':',
      )?.used ?? 0) >= 1
    ) {
      return false
    }
    if (repo.network) {
      const acc = accountKey(repo, e)
      const accWin = this.window(acc, cfg)
      const srcWin = this.window(acc + '/' + key, cfg)
      if (accWin.until_ms > now || srcWin.until_ms > now) return false
      const accUsed =
        (this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + acc + ':')?.used ?? 0) +
        (simReserve?.accountWindowKey === acc ? 1 : 0)
      const srcUsed =
        (this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + acc + '/' + key + ':')
          ?.used ?? 0) + (simReserve?.sourceWindowKey === acc + '/' + key ? 1 : 0)
      if (accUsed >= (accWin.probing ? 1 : accWin.width)) return false
      if (srcUsed >= (srcWin.probing ? 1 : srcWin.width)) return false
    }
    // Enforce exclusive recovery probe slots (matching `admit()`), deduplicating repeated groups!
    for (const group of new Set([accountKey(repo, e), 'e:' + key, ...e.groups.map((g) => 'g:' + g)])) {
      const probeExtra = simReserve?.probeGroups?.has(group) ? 1 : 0
      if (
        this.row('SELECT 1 FROM health WHERE k=?', group) &&
        (this.row('SELECT used FROM slot_counts WHERE bucket=?', 'probe:' + group + ':')?.used ??
          0) +
          probeExtra >=
          1
      ) {
        return false
      }
    }
    return true
  }
  // Shared reader probe workspace resolver matching scheduler `intent()` exactly (R37 P2-09):
  // - Resolves current writer dependencies BEFORE returning any stale persisted `t.work`!
  // - If `t` depends on a single completed writer, returns `t.work` ONLY if it already matches
  //   that exact writer workspace (`path`, `identity`, `sourceTask`, `originKind`), else returns
  //   `undefined` (so stale repo-root bindings NEVER qualify for incompatible repo-host reuse!).
  // - Otherwise (no deps OR depending solely on completed readers), returns validated repo lease!
  resolveReaderProbeWork(
    t: Task,
    repo: Repo,
    originCache?: Map<string, WorkspaceLease | null>,
    depCache?: Map<string, Task | null>,
  ): WorkspaceLease | undefined {
    if (t.node.access !== 'ro' || t.spec.resume) return t.work
    if (t.node.deps.length) {
      const writers = this.depTasks(t.run, t.node.deps, { spec: t.spec, cache: depCache }).filter(
        (d) => d.work?.writer,
      )
      if (writers.length === 1 && writers[0].work) {
        const w = writers[0]
        const expectedOriginKind = w.work!.kind === 'copy' ? 'copy' : 'git'
        if (
          t.work &&
          t.work.kind === 'reader' &&
          t.work.path === w.work!.path &&
          t.work.identity === w.work!.identity &&
          (!t.work.sourceTask || t.work.sourceTask === w.id) &&
          t.work.originKind === expectedOriginKind
        ) {
          return t.work
        }
        return undefined
      }
      if (
        t.work &&
        t.work.kind === 'reader' &&
        t.work.path === repo.path &&
        !t.work.sourceTask &&
        (!t.work.originKind || t.work.originKind === 'repo')
      ) {
        return t.work
      }
    } else if (t.work) {
      return t.work
    }
    let orig = originCache?.get(repo.path)
    if (orig === undefined) {
      try {
        orig = inspect(repo, repo.path, false)
      } catch {
        orig = null
      }
      originCache?.set(repo.path, orig)
    }
    return orig ?? undefined
  }
  hasOpenCapacity(t: Task, router: Router, keys: string[]): boolean {
    const cfg = router.cfg
    const repo = cfg.repos[t.spec.repo]
    if (!repo) return true
    const now = Date.now()
    const resumeSession = t.spec.resume ? t.resumeSession : undefined
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      if (this.isEndpointOpen(repo, e, key, cfg, now, resumeSession)) return true
    }
    return false
  }
  private hasRouteBudget(
    t: Task,
    e: Endpoint,
    key: string,
    cfg: Config,
    includeHeld = true,
    simReserve?: SimulatedReservation,
  ): boolean {
    const budgets: [string, number][] = [
      ['day:' + today(), cfg.daily],
      ['run:' + t.run, cfg.perRun],
      ['task:' + t.id, cfg.perTask],
    ]
    if (e.pricing) {
      const p = cfg.money
      if (
        !p ||
        (t.firstReserve !== undefined && e.pricing.reserve > t.firstReserve * p.maxUpgradeRatio)
      ) {
        return false
      }
      budgets.push(
        ['usd:day:' + today(), p.daily],
        ['usd:run:' + t.run, p.perRun],
        ['usd:task:' + t.id, p.perTask],
      )
      if (e.pricing.daily !== undefined)
        budgets.push(['usd:source:' + key + ':' + today(), e.pricing.daily])
    }
    for (const [bucket, cap] of budgets) {
      const reservation = bucket.startsWith('usd:') ? e.pricing!.reserve : e.cost
      // R28 P2-02 & P2-04: Read `spent`, `held`, and transactionally maintained `provisional`
      // from one atomic PK lookup (O(1) & 100% snapshot-consistent across concurrent receipts!).
      const row = this.row(
        'SELECT spent, held, provisional FROM funds WHERE k=?',
        bucket,
      ) as { spent: number; held: number; provisional: number } | undefined
      const simExtra = includeHeld ? (simReserve?.fundsDelta?.get(bucket) ?? 0) : 0
      const spent = row?.spent ?? 0
      const provisional = bucket.startsWith('usd:') ? (row?.provisional ?? 0) : 0
      const used = includeHeld
        ? spent + (row?.held ?? 0) + simExtra
        : Math.max(0, spent - provisional)
      if (used + reservation > cap) return false
    }
    return true
  }
  // Check whether ANY route in `keys` is within budget (`includeHeld = false` checks only
  // irreversible `spent` so permanently over-budget tasks transition cleanly to `'blocked'`
  // without prematurely killing tasks temporarily blocked on a peer's refundable `held` funds).
  hasAnyRouteWithinBudget(
    t: Task,
    router: Router,
    keys: string[],
    includeHeld = false,
  ): boolean {
    const cfg = router.cfg
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      if (this.hasRouteBudget(t, e, key, cfg, includeHeld)) return true
    }
    return false
  }
  // Check whether ANY route in `keys` is BOTH currently open (slots/window/session/probe) AND
  // currently fundable (`spent + held + reservation <= cap`), so unfundable aged writers never
  // activate the writer memory hold and starve affordable readers.
  hasOpenBudgetedRoute(
    t: Task,
    router: Router,
    keys: string[],
    simReserve?: SimulatedReservation,
  ): boolean {
    const cfg = router.cfg
    const repo = cfg.repos[t.spec.repo]
    if (!repo) return true
    const now = Date.now()
    const resumeSession = t.spec.resume ? t.resumeSession : undefined
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      if (!this.isEndpointOpen(repo, e, key, cfg, now, resumeSession, simReserve)) continue
      if (this.hasRouteBudget(t, e, key, cfg, true, simReserve)) return true
    }
    return false
  }
  // Minimum cold-start memory requirement across all currently open & funded routes, or Infinity
  // if no route is currently open & funded.
  minOpenBudgetedMemoryMiB(t: Task, router: Router, keys: string[]): number {
    const cfg = router.cfg
    const repo = cfg.repos[t.spec.repo]
    if (!repo) return Infinity
    const writer = t.node.access === 'rw'
    const now = Date.now()
    const resumeSession = t.spec.resume ? t.resumeSession : undefined
    let minMiB = Infinity
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      if (!this.isEndpointOpen(repo, e, key, cfg, now, resumeSession)) continue
      if (!this.hasRouteBudget(t, e, key, cfg, true)) continue
      const need = estimate(cfg.admission, e, writer)
      if (need < minMiB) minMiB = need
    }
    return minMiB
  }
  // Read-only memory-affordability check matching `admit()` placement (warm-host attach OR cold
  // start) AND funds budget against currently open candidate routes so ineligible head tasks yield
  // their caller's turn to smaller affordable tasks within the same caller ahead of singleton churn.
  // R31 P2-09: Cache BOTH positive and negative pending-work checks against
  // `(_pendingRoVersion, _pendingRwVersion)` so idle/paused-only backlogs stay O(1) without
  // re-scanning thousands of paused tasks on every tick or staggered host retirement!
  hasPendingWork(): boolean {
    this.syncExternalPendingVersions()
    const roCached = this._pendingClassCache.ro
    const rwCached = this._pendingClassCache.rw
    if (
      roCached &&
      roCached.version === this._pendingRoVersion &&
      rwCached &&
      rwCached.version === this._pendingRwVersion
    ) {
      const hasPending = roCached.itemsById.size > 0 || rwCached.itemsById.size > 0
      this._hasPendingWorkCache = {
        roVer: this._pendingRoVersion,
        rwVer: this._pendingRwVersion,
        hasPending,
      }
      return hasPending
    }
    if (
      this._hasPendingWorkCache &&
      this._hasPendingWorkCache.roVer === this._pendingRoVersion &&
      this._hasPendingWorkCache.rwVer === this._pendingRwVersion
    ) {
      return this._hasPendingWorkCache.hasPending
    }
    const hasPending = Boolean(
      this.row(
        "SELECT 1 FROM tasks t JOIN runs r ON r.id=t.run WHERE t.phase IN ('queued','waiting') AND r.paused=0 LIMIT 1",
      ),
    )
    this._hasPendingWorkCache = {
      roVer: this._pendingRoVersion,
      rwVer: this._pendingRwVersion,
      hasPending,
    }
    return hasPending
  }
  lastAdmitHadTransientError(): boolean {
    return this._lastAdmitHadTransientError
  }
  // R35 P2-06 & R36 P2-15: Consume transient admission error flag on read (per-class or boolean)
  // so a previous admission's transient error can NEVER cause indefinite 250ms polling or cross-
  // class wakeups!
  consumeLastAdmitTransientError(): boolean {
    const had = this._lastAdmitHadTransientError
    this._lastAdmitHadTransientError = false
    this._lastAdmitTransientClasses = { ro: false, rw: false }
    return had
  }
  consumeLastAdmitTransientClasses(): { ro: boolean; rw: boolean } {
    const cls = this._lastAdmitTransientClasses
    this._lastAdmitHadTransientError = false
    this._lastAdmitTransientClasses = { ro: false, rw: false }
    return cls
  }
  // R34 P2-02, R35 P2-02 & R36 P2-09/P2-10/P2-11: Admission-feasibility assessment before
  // enqueuing off-thread reader facts workers!
  // - Requires positive confirmation (`Boolean(probe && probe.path === repo.path)`) before
  //   permitting repo-host warm reuse (excluding unbound writer-dependent readers!).
  // - Preserves distinct transient-inaccessibility status (`accessibleKeys`, `hadTransientError`)
  //   so transient marker failures never qualify for priority holds!
  // - Caches host rejection cursors & gate-level feasibility per reuse domain (eliminating O(R*H)
  //   quadratic host scanning under saturation!).
  assessReaderPlacement(
    t: Task,
    repo: Repo,
    keys: string[],
    router: Router,
    gate: Admission,
    unverifiable: boolean,
    hostExistCache?: ReaderHostFeasibilityCache,
    originCache?: Map<string, WorkspaceLease | null>,
    depCache?: Map<string, Task | null>,
  ): ReaderPlacementAssessment {
    const cfg = router.cfg
    const now = Date.now()
    const resumeSession = t.spec.resume ? t.resumeSession : undefined
    const adaptive =
      cfg.admission.workerBudgetMiB === 'auto' || Boolean(cfg.admission.adaptiveMemory)
    let readerTargetsRepoPath: boolean | undefined
    const checkTargetsRepoPath = (): boolean => {
      if (readerTargetsRepoPath !== undefined) return readerTargetsRepoPath
      if (!t.node.deps.length) {
        readerTargetsRepoPath = true
        return true
      }
      const probe = this.resolveReaderProbeWork(t, repo, originCache, depCache)
      // R36 P2-09: Require positive confirmation of repo-root work; `undefined` means unbound
      // writer-dependent reader or failed inspect and MUST NOT qualify for repo-host reuse!
      readerTargetsRepoPath = Boolean(probe && probe.path === repo.path)
      return readerTargetsRepoPath
    }
    const loadAttachableHosts = (): Map<string, FeasibleReaderHostRow[]> => {
      if (hostExistCache?.byRepoSource) return hostExistCache.byRepoSource
      const byRepoSource = new Map<string, FeasibleReaderHostRow[]>()
      const rows = this.rows(
        `SELECT h.id, h.state, h.used_lanes AS used, h.width, h.base, h.extra, o.job AS seed_job
         FROM hosts h
         JOIN dispatch_outbox o ON o.attempt_id = h.id
         WHERE h.writer = 0
           AND h.state IN ('starting', 'running')
           AND h.used_lanes < h.width
           AND (h.state = 'running' OR EXISTS(
             SELECT 1 FROM host_attempts ha
             LEFT JOIN actions ac ON ac.attempt = ha.attempt
             WHERE ha.attempt = h.id AND (ha.closed = 0 OR ac.state = 'completed')
           ))`,
      ) as {
        id: string
        state: string
        used: number
        width: number
        base: number
        extra: number
        seed_job: string
      }[]
      for (const r of rows) {
        let seed: Job
        try {
          seed = JSON.parse(r.seed_job) as Job
        } catch {
          continue
        }
        if (
          !seed ||
          !seed.repoKey ||
          !seed.source ||
          !seed.repo ||
          !seed.endpoint ||
          !seed.workspace ||
          typeof seed.generation !== 'string'
        )
          continue
        const rk = seed.repoKey + '\0' + seed.source
        let list = byRepoSource.get(rk)
        if (!list) {
          list = []
          byRepoSource.set(rk, list)
        }
        list.push({
          id: r.id,
          state: r.state,
          used: Number(r.used),
          width: Number(r.width),
          base: Number(r.base),
          extra: Number(r.extra),
          workPath: seed.workspace.path,
          gen: seed.generation,
          profKey: profileKey(seed.repo, seed.endpoint),
          secFp: securityFingerprint(seed.repo, seed.endpoint, false),
        })
      }
      if (hostExistCache) hostExistCache.byRepoSource = byRepoSource
      return byRepoSource
    }
    const readGen = (e: Endpoint): string | undefined => {
      const pk = profileKey(repo, e)
      const cached = hostExistCache?.genByProfile?.get(pk)
      if (cached) return cached.ok ? cached.gen : undefined
      let res: { ok: true; gen: string } | { ok: false }
      try {
        res = { ok: true, gen: generation(repo, e) }
      } catch (err) {
        if (isTransientFsError(err)) res = { ok: false }
        else throw err
      }
      if (hostExistCache) {
        hostExistCache.genByProfile ??= new Map()
        hostExistCache.genByProfile.set(pk, res)
      }
      return res.ok ? res.gen : undefined
    }
    const accessibleKeys: string[] = []
    let hadTransientError = false
    let feasible = false
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      if (!this.isEndpointOpen(repo, e, key, cfg, now, resumeSession)) continue
      if (!this.hasRouteBudget(t, e, key, cfg, true)) continue
      const gen = readGen(e)
      if (gen === undefined) {
        hadTransientError = true
        continue
      }
      accessibleKeys.push(key)
      if (feasible) continue
      if (gate.canRun(e, false, undefined, false)) {
        feasible = true
        continue
      }
      if (!unverifiable && !t.spec.resume && checkTargetsRepoPath()) {
        const byRepoSource = loadAttachableHosts()
        const compatibleList = byRepoSource.get(t.spec.repo + '\0' + key)
        if (!compatibleList?.length) continue
        const width = cfg.admission.maxMux[e.engine]
        const extra = width > 1 ? engineSessionMiB(cfg.admission, e.engine) : 0
        const memMiB = estimate(cfg.admission, e, false)
        const pk = profileKey(repo, e)
        const secFp = securityFingerprint(repo, e, false)
        // R36 P2-11: Cache host rejection cursors & gate rejections per reuse domain so N
        // same-repo readers scan each rejected host at most ONCE per gate!
        const domKey = `${t.spec.repo}\0${key}\0${pk}\0${secFp}\0${gen}\0${width}\0${extra}\0${memMiB}\0${repo.path}`
        let domState = hostExistCache?.domainState?.get(domKey)
        if (!domState) {
          const busyHosts: FeasibleReaderHostRow[] = []
          const idleHosts: FeasibleReaderHostRow[] = []
          for (const h of compatibleList) {
            if (
              h.workPath !== repo.path ||
              h.width !== width ||
              h.extra !== extra ||
              h.base !== memMiB ||
              h.profKey !== pk ||
              h.secFp !== secFp ||
              h.gen !== gen
            )
              continue
            if (h.used > 0) busyHosts.push(h)
            else if (h.state === 'running') idleHosts.push(h)
          }
          domState = {
            busy: { hosts: busyHosts, cursor: 0 },
            idle: { hosts: idleHosts, cursor: 0 },
            gateRef: gate,
            rejectedAtGate: new Map(),
          }
          if (hostExistCache) {
            hostExistCache.domainState ??= new Map()
            hostExistCache.domainState.set(domKey, domState)
          }
        } else if (domState.gateRef !== gate) {
          domState.gateRef = gate
          domState.busy.cursor = 0
          domState.idle.cursor = 0
          domState.rejectedAtGate.clear()
        }
        if (width > 1 && domState.busy.cursor < domState.busy.hosts.length) {
          if (!domState.rejectedAtGate.get('busy')) {
            if (!gate.canRun(e, false, extra, false)) {
              domState.rejectedAtGate.set('busy', true)
            } else {
              while (
                domState.busy.cursor < domState.busy.hosts.length &&
                !gate.canAttachToHost(domState.busy.hosts[domState.busy.cursor].id, extra)
              ) {
                domState.busy.cursor++
              }
              if (domState.busy.cursor < domState.busy.hosts.length) {
                feasible = true
                continue
              }
            }
          }
        }
        if (repo.warmMs > 0 && domState.idle.cursor < domState.idle.hosts.length) {
          if (!domState.rejectedAtGate.get('idle')) {
            const delta = adaptive ? extra : 0
            if (!gate.canRun(e, false, delta, true)) {
              domState.rejectedAtGate.set('idle', true)
            } else {
              while (
                domState.idle.cursor < domState.idle.hosts.length &&
                !gate.canAttachToHost(domState.idle.hosts[domState.idle.cursor].id, delta)
              ) {
                domState.idle.cursor++
              }
              if (domState.idle.cursor < domState.idle.hosts.length) {
                feasible = true
                continue
              }
            }
          }
        }
      }
    }
    return { feasible, accessibleKeys, hadTransientError }
  }
  hasFeasibleReaderPlacement(
    t: Task,
    repo: Repo,
    keys: string[],
    router: Router,
    gate: Admission,
    unverifiable: boolean,
    hostExistCache?: ReaderHostFeasibilityCache,
    originCache?: Map<string, WorkspaceLease | null>,
    depCache?: Map<string, Task | null>,
  ): boolean {
    return this.assessReaderPlacement(
      t,
      repo,
      keys,
      router,
      gate,
      unverifiable,
      hostExistCache,
      originCache,
      depCache,
    ).feasible
  }
  hasAffordableRoute(
    t: Task,
    router: Router,
    gate: Admission,
    keys: string[],
    work?: WorkspaceLease,
    facts?: RepoFacts,
    simReserve?: SimulatedReservation,
    domainCache?: SweepDomainHostCache,
  ): boolean {
    const cfg = router.cfg
    const repo = cfg.repos[t.spec.repo]
    if (!repo) return true
    const writer = t.node.access === 'rw'
    const now = Date.now()
    const resumeSession = t.spec.resume ? t.resumeSession : undefined
    const adaptive =
      cfg.admission.workerBudgetMiB === 'auto' || Boolean(cfg.admission.adaptiveMemory)
    const normalizedWork =
      work && work.kind === 'reader' ? normalizeReaderLease(work, repo.path) : work
    const hostByDomain: SweepDomainHostCache = domainCache ?? new Map()
    let transientError: unknown
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      if (!this.isEndpointOpen(repo, e, key, cfg, now, resumeSession, simReserve)) continue
      if (!this.hasRouteBudget(t, e, key, cfg, true, simReserve)) continue
      // R35 P2-07: Verify generation marker availability for ALL routes (including writers and
      // cold-only routes!) so inaccessible routes never qualify for priority holds while healthy
      // fallback routes remain selectable!
      let gen: string
      try {
        gen = generation(repo, e)
      } catch (err) {
        if (isTransientFsError(err)) {
          transientError ??= err
          continue
        }
        throw err
      }
      if (!writer && !t.spec.resume && normalizedWork) {
        const probeJob = {
          attempt: '',
          source: key,
          endpoint: e,
          repo,
          facts,
          repoKey: t.spec.repo,
          memoryMiB: estimate(cfg.admission, e, false),
          generation: gen,
          workspace: normalizedWork,
        } as Job
        if (eligible(probeJob)) {
          const { key: domain, extra } = layout(probeJob, cfg.admission)
          const domCacheKey = domain + ':' + Number(repo.warmMs > 0)
          let domEntry = hostByDomain.get(domCacheKey)
          if (!domEntry) {
            const rows = this.rows(
              `SELECT id, state, used_lanes AS used, width, created
               FROM hosts
               WHERE domain=? AND state IN ('starting','running') AND used_lanes < width
                 AND (? OR used_lanes > 0)
                 AND (state = 'running' OR EXISTS(
                   SELECT 1 FROM host_attempts ha
                   LEFT JOIN actions ac ON ac.attempt = ha.attempt
                   WHERE ha.attempt = hosts.id AND (ha.closed = 0 OR ac.state = 'completed')
                 ))`,
              domain,
              Number(repo.warmMs > 0),
            ) as DomainHostRow[]
            domEntry = buildDomainHostEntry(rows, gate)
            hostByDomain.set(domCacheKey, domEntry)
          }
          if (pickAttachableHost(domEntry, gate, 0, e, key, extra, adaptive, false)) {
            return true
          }
        }
      }
      if (gate.canRun(e, writer, undefined, false)) return true
    }
    if (transientError) throw transientError
    return false
  }
  artifactDir(ref: string): string {
    const outbox = this.row('SELECT 1 FROM dispatch_outbox WHERE attempt_id=?', ref)
    if (outbox) return dir(ref)
    const intArt = this.row('SELECT 1 FROM integration_artifacts WHERE id=?', ref)
    if (intArt) return dir(ref)
    throw Error('Unknown artifact')
  }
  task(t: string) {
    const row = this.row('SELECT data FROM tasks WHERE id=?', t)
    check(row, 'Unknown task')
    return this.decode(row)
  }
  all(run: string) {
    const specRow = this.row('SELECT spec FROM run_specs WHERE run=?', run)
    const spec = specRow ? (JSON.parse(specRow.spec) as Submit) : undefined
    return this.rows('SELECT data FROM tasks WHERE run=? ORDER BY rowid', run).map((row) =>
      this.decodeWithSpec(row, spec),
    )
  }
  // Targeted O(|deps| * log N) dependency loader using the `UNIQUE(run, name)` index + optional
  // shared spec/task cache instead of decoding the entire run graph on every dependent task.
  depTasks(
    run: string,
    depIds: string[],
    opts?: { spec?: Submit; cache?: Map<string, Task | null> },
  ): Task[] {
    if (!depIds.length) return []
    let spec = opts?.spec
    if (!spec) {
      const specRow = this.row('SELECT spec FROM run_specs WHERE run=?', run)
      if (specRow) spec = JSON.parse(specRow.spec) as Submit
    }
    const seen = new Set<string>()
    const out: Task[] = []
    for (const depId of depIds) {
      if (seen.has(depId)) continue
      seen.add(depId)
      const cacheKey = run + '\0' + depId
      let dep: Task | null | undefined = opts?.cache?.get(cacheKey)
      if (dep === undefined) {
        const row = this.row('SELECT data FROM tasks WHERE run=? AND name=?', run, depId)
        dep = row ? this.decodeWithSpec(row, spec) : null
        opts?.cache?.set(cacheKey, dep)
      }
      if (dep) out.push(dep)
    }
    return out
  }
  once(k: string, args: unknown, f: () => any) {
    const digest = hash(stable(args)),
      prior = this.row('SELECT * FROM requests WHERE k=?', k)
    if (prior) {
      check(prior.digest === digest, 'Idempotency conflict')
      check(
        prior.status !== 'pending' && prior.response != null,
        'Operation already in progress for key ' + k,
      )
      return JSON.parse(prior.response)
    }
    const result = f()
    this.exec(
      "INSERT INTO requests(k,digest,response,status) VALUES(?,?,?,'completed')",
      k,
      digest,
      JSON.stringify(result),
    )
    return result
  }
  // P2-01: Atomic request idempotency pre-reservation so async pre-control work
  // (e.g., `restoreQuarantinedForRetryAsync`) NEVER fires on replayed or conflicting keys!
  reserveRequest(k: string, args: unknown): { cached: any } | { reserved: true; digest: string } {
    const digest = hash(stable(args))
    return this.tx(() => {
      const prior = this.row('SELECT digest, response, status FROM requests WHERE k=?', k)
      if (prior) {
        check(prior.digest === digest, 'Idempotency conflict')
        if (prior.status !== 'pending' && prior.response != null) {
          return { cached: JSON.parse(prior.response) }
        }
        throw Error('Operation already in progress for key ' + k)
      }
      this.exec("INSERT INTO requests(k,digest,response,status) VALUES(?,?,NULL,'pending')", k, digest)
      return { reserved: true as const, digest }
    })
  }
  releasePendingRequest(k: string, digest: string) {
    this.exec("DELETE FROM requests WHERE k=? AND digest=? AND status='pending'", k, digest)
  }
  cleanupStalePendingControlRequests() {
    this.exec(
      "DELETE FROM requests WHERE k LIKE 'control:%' AND status='pending' AND NOT EXISTS (SELECT 1 FROM integrations WHERE req_key = requests.k)",
    )
  }
  // P1-02, P2-01 & A4: Lock-free CAS verification & workspace-backed self-heal helper!
  // Executes 100% OUTSIDE `BEGIN IMMEDIATE` (zero SQLite write-lock file reads!).
  // R41 P2-12: Metadata-only planner for Git Writer CAS verification! Returns `{ done: true }`
  // immediately on hot-path `cas_objects` stat cache hits (zero worker spawns), or `{ done: false,
  // uncached }` listing only objects needing off-thread SHA-256 verification or workspace repair!
  planGitWriterCasProof(
    job: Job,
    result: Outcome,
  ):
    | {
        done: true
        prep:
          | { ok: true; proofs: Map<string, CasFileMeta> }
          | { ok: false; reason: string; proofs: Map<string, CasFileMeta> }
      }
    | {
        done: false
        strict: boolean
        cachedProofs: [string, CasFileMeta][]
        uncached: { digest: string; entries: { path: string; mode: number }[] }[]
      } {
    const isLocalBackpressure = Boolean(result.localBackpressure && !result.uncertain)
    const needsStrictWriterVerify =
      job.workspace.writer &&
      !result.prepareFailed &&
      result.fault !== 'environment_changed' &&
      !isLocalBackpressure &&
      !result.fault &&
      Boolean(result.verified) &&
      (result.deniedOps ?? 0) === 0 &&
      !result.uncertain &&
      Boolean(result.checkpoint)
    const writerVerifyMismatch =
      (job.workspace.writer &&
        !result.prepareFailed &&
        result.fault !== 'environment_changed' &&
        !isLocalBackpressure &&
        !result.fault &&
        !result.uncertain &&
        Boolean(result.verificationMismatch)) ||
      (needsStrictWriterVerify &&
        (typeof result.verifiedDigest !== 'string' ||
          !/^[0-9a-f]{64}$/.test(result.verifiedDigest) ||
          result.verifiedDigest !== result.checkpoint))
    const strictRequired =
      job.workspace.kind === 'git' && needsStrictWriterVerify && !writerVerifyMismatch
    const proofs = new Map<string, CasFileMeta>()
    if (job.workspace.kind !== 'git' || !job.workspace.writer || !result.checkpoint) {
      return { done: true, prep: { ok: true, proofs } }
    }
    const changesFile = join(dir(job.attempt), 'changes')
    const ckptFile = join(dir(job.attempt), 'checkpoint')
    // R42 P2-11: Use throwing `probeFileExistsStrict()` and rethrow transient FS errors so
    // `EIO`/`EMFILE` during CAS planning defers retry instead of permanently blocking a writer!
    if (strictRequired) {
      if (typeof result.checkpoint !== 'string' || !/^[0-9a-f]{64}$/.test(result.checkpoint)) {
        return {
          done: true,
          prep: {
            ok: false,
            reason: 'CAS_INTEGRITY_FAILED: invalid checkpoint digest format',
            proofs,
          },
        }
      }
      if (!probeFileExistsStrict(ckptFile) || !probeFileExistsStrict(changesFile)) {
        return {
          done: true,
          prep: {
            ok: false,
            reason: 'CAS_INTEGRITY_FAILED: missing checkpoint or changes artifact',
            proofs,
          },
        }
      }
    } else if (!probeFileExistsStrict(changesFile)) {
      return { done: true, prep: { ok: true, proofs } }
    }
    let items: any
    try {
      items = JSON.parse(readFileSync(changesFile, 'utf8'))
      if (!Array.isArray(items)) throw Error('changes is not an array')
      if (strictRequired) {
        const ckpt = JSON.parse(readFileSync(ckptFile, 'utf8'))
        const fullRecomputed =
          ckpt &&
          typeof ckpt === 'object' &&
          typeof ckpt.staged === 'string' &&
          Array.isArray(ckpt.files)
            ? hash(stable([ckpt.workspace, ckpt.staged, ckpt.files]))
            : null
        if (
          !ckpt ||
          typeof ckpt !== 'object' ||
          typeof ckpt.staged !== 'string' ||
          ckpt.digest !== result.checkpoint ||
          fullRecomputed !== result.checkpoint ||
          fullRecomputed !== result.verifiedDigest ||
          stable(ckpt.workspace) !== stable(job.workspace) ||
          !Array.isArray(ckpt.files) ||
          typeof ckpt.filesDigest !== 'string' ||
          hash(stable(ckpt.files)) !== ckpt.filesDigest ||
          stable(items) !== stable(ckpt.files)
        ) {
          return {
            done: true,
            prep: {
              ok: false,
              reason:
                'CAS_INTEGRITY_FAILED: checkpoint manifest, full digest, workspace lease, or changes file do not match',
              proofs,
            },
          }
        }
      }
    } catch (e) {
      if (isTransientFsError(e)) throw e
      return {
        done: true,
        prep: strictRequired
          ? {
              ok: false,
              reason: 'CAS_INTEGRITY_FAILED: corrupt checkpoint changes file: ' + String(e),
              proofs,
            }
          : { ok: true, proofs },
      }
    }
    const entriesByDigest = new Map<string, { path: string; mode: number }[]>()
    for (const item of items) {
      if (item?.deleted || item?.directory) continue
      if (
        typeof item?.path !== 'string' ||
        typeof item?.digest !== 'string' ||
        !/^[0-9a-f]{64}$/.test(item.digest) ||
        typeof item?.mode !== 'number'
      ) {
        if (strictRequired) {
          return {
            done: true,
            prep: {
              ok: false,
              reason:
                'CAS_INTEGRITY_FAILED: invalid checkpoint file entry: ' + String(item?.path ?? '?'),
              proofs,
            },
          }
        }
        continue
      }
      const list = entriesByDigest.get(item.digest)
      if (list) list.push({ path: item.path, mode: item.mode })
      else entriesByDigest.set(item.digest, [{ path: item.path, mode: item.mode }])
    }
    const uncached: { digest: string; entries: { path: string; mode: number }[] }[] = []
    for (const [digest, fileEntries] of entriesByDigest) {
      const objPath = join(state, 'objects', digest)
      const st = lstatSync(objPath, { bigint: true, throwIfNoEntry: false })
      let cachedHit: CasFileMeta | null = null
      if (st && st.isFile() && !st.isSymbolicLink()) {
        const curMeta = casMetaFromStat(st)
        const existing = this.row(
          'SELECT verified_identity, verified_size, verified_mtime_ns, verified_ctime_ns FROM cas_objects WHERE digest=?',
          digest,
        )
        if (
          existing &&
          existing.verified_identity === curMeta.curId &&
          Number(existing.verified_size) === curMeta.curSize &&
          existing.verified_mtime_ns === curMeta.curMtime &&
          existing.verified_ctime_ns === curMeta.curCtime
        ) {
          cachedHit = curMeta
        }
      }
      if (cachedHit) proofs.set(digest, cachedHit)
      else uncached.push({ digest, entries: fileEntries })
    }
    if (!uncached.length) {
      return { done: true, prep: { ok: true, proofs } }
    }
    return {
      done: false,
      strict: strictRequired,
      cachedProofs: [...proofs.entries()],
      uncached,
    }
  }
  private prepareGitWriterCasProofOffLock(
    job: Job,
    result: Outcome,
    strictRequired: boolean,
  ):
    | { ok: true; proofs: Map<string, CasFileMeta> }
    | { ok: false; reason: string; proofs: Map<string, CasFileMeta> } {
    const proofs = new Map<string, CasFileMeta>()
    if (job.workspace.kind !== 'git' || !job.workspace.writer || !result.checkpoint) {
      return { ok: true, proofs }
    }
    const changesFile = join(dir(job.attempt), 'changes')
    const ckptFile = join(dir(job.attempt), 'checkpoint')
    // P1-01 & R42 P2-11: Zero bypass for real Git Writers entering `succeeded`, preserving
    // transient FS errors instead of converting them into permanent corruption!
    if (strictRequired) {
      if (typeof result.checkpoint !== 'string' || !/^[0-9a-f]{64}$/.test(result.checkpoint)) {
        return {
          ok: false,
          reason: 'CAS_INTEGRITY_FAILED: invalid checkpoint digest format',
          proofs,
        }
      }
      if (!probeFileExistsStrict(ckptFile) || !probeFileExistsStrict(changesFile)) {
        return {
          ok: false,
          reason: 'CAS_INTEGRITY_FAILED: missing checkpoint or changes artifact',
          proofs,
        }
      }
    } else if (!probeFileExistsStrict(changesFile)) {
      return { ok: true, proofs }
    }
    let items: any
    try {
      items = JSON.parse(readFileSync(changesFile, 'utf8'))
      if (!Array.isArray(items)) throw Error('changes is not an array')
      if (strictRequired) {
        const ckpt = JSON.parse(readFileSync(ckptFile, 'utf8'))
        const fullRecomputed =
          ckpt &&
          typeof ckpt === 'object' &&
          typeof ckpt.staged === 'string' &&
          Array.isArray(ckpt.files)
            ? hash(stable([ckpt.workspace, ckpt.staged, ckpt.files]))
            : null
        if (
          !ckpt ||
          typeof ckpt !== 'object' ||
          typeof ckpt.staged !== 'string' ||
          ckpt.digest !== result.checkpoint ||
          fullRecomputed !== result.checkpoint ||
          fullRecomputed !== result.verifiedDigest ||
          stable(ckpt.workspace) !== stable(job.workspace) ||
          !Array.isArray(ckpt.files) ||
          typeof ckpt.filesDigest !== 'string' ||
          hash(stable(ckpt.files)) !== ckpt.filesDigest ||
          stable(items) !== stable(ckpt.files)
        ) {
          return {
            ok: false,
            reason:
              'CAS_INTEGRITY_FAILED: checkpoint manifest, full digest, workspace lease, or changes file do not match',
            proofs,
          }
        }
      }
    } catch (e) {
      if (isTransientFsError(e)) throw e
      return strictRequired
        ? {
            ok: false,
            reason: 'CAS_INTEGRITY_FAILED: corrupt checkpoint changes file: ' + String(e),
            proofs,
          }
        : { ok: true, proofs }
    }

    const entriesByDigest = new Map<string, { path: string; mode: number }[]>()
    for (const item of items) {
      if (item?.deleted || item?.directory) continue
      if (
        typeof item?.path !== 'string' ||
        typeof item?.digest !== 'string' ||
        !/^[0-9a-f]{64}$/.test(item.digest) ||
        typeof item?.mode !== 'number'
      ) {
        if (strictRequired) {
          return {
            ok: false,
            reason:
              'CAS_INTEGRITY_FAILED: invalid checkpoint file entry: ' + String(item?.path ?? '?'),
            proofs,
          }
        }
        continue
      }
      const list = entriesByDigest.get(item.digest)
      if (list) list.push({ path: item.path, mode: item.mode })
      else entriesByDigest.set(item.digest, [{ path: item.path, mode: item.mode }])
    }

    for (const [digest, fileEntries] of entriesByDigest) {
      const objPath = join(state, 'objects', digest)
      const st = lstatSync(objPath, { bigint: true, throwIfNoEntry: false })
      let verifiedMeta: CasFileMeta | null = null
      if (st && st.isFile() && !st.isSymbolicLink()) {
        const curMeta = casMetaFromStat(st)
        const existing = this.row(
          'SELECT verified_identity, verified_size, verified_mtime_ns, verified_ctime_ns FROM cas_objects WHERE digest=?',
          digest,
        )
        if (
          existing &&
          existing.verified_identity === curMeta.curId &&
          Number(existing.verified_size) === curMeta.curSize &&
          existing.verified_mtime_ns === curMeta.curMtime &&
          existing.verified_ctime_ns === curMeta.curCtime
        ) {
          verifiedMeta = curMeta
        } else {
          // Off-lock full SHA-256 verification (ZERO SQLite write lock held!)
          verifiedMeta = preVerifyExistingCasObject(objPath, digest)
        }
      }
      // Missing or corrupt CAS object -> attempt lock-free atomic self-heal from verified workspace!
      if (!verifiedMeta && strictRequired) {
        for (const fe of fileEntries) {
          const repaired = repairCasObjectFromWorkspace(
            job.workspace.path,
            fe.path,
            fe.mode,
            digest,
          )
          if (repaired) {
            verifiedMeta = repaired
            break
          }
        }
      }
      if (!verifiedMeta) {
        if (strictRequired) {
          return {
            ok: false,
            reason:
              'CAS_INTEGRITY_FAILED: missing or corrupt checkpoint CAS object ' +
              digest.slice(0, 12) +
              ' for ' +
              fileEntries[0].path,
            proofs,
          }
        }
        continue
      }
      proofs.set(digest, verifiedMeta)
    }
    return { ok: true, proofs }
  }
  recordAttemptCasRefs(attemptId: string, proofs?: Map<string, CasFileMeta>) {
    if (!proofs || !proofs.size) return
    const now = Date.now()
    for (const [d, meta] of proofs) {
      this.exec(
        "INSERT INTO cas_objects(digest,state,created,updated,pending_since,verified_identity,verified_size,verified_mtime_ns,verified_ctime_ns) VALUES(?,'live',?,?,NULL,?,?,?,?) ON CONFLICT(digest) DO UPDATE SET state='live',updated=excluded.updated,pending_since=NULL,verified_identity=excluded.verified_identity,verified_size=excluded.verified_size,verified_mtime_ns=excluded.verified_mtime_ns,verified_ctime_ns=excluded.verified_ctime_ns",
        d,
        now,
        now,
        meta.curId,
        meta.curSize,
        meta.curMtime,
        meta.curCtime,
      )
      this.exec(
        'INSERT OR IGNORE INTO cas_refs(attempt,digest,created) VALUES(?,?,?)',
        attemptId,
        d,
        now,
      )
    }
  }
  create(
    run: string,
    spec: Submit,
    node: NodeSpec,
    parent?: string,
    pinned?: boolean,
    pinIdentity?: string,
    resumeSnap?: {
      resumeFrom: string
      resumeSession: string
      resumeSource: string
      resumeUsage?: Record<string, number>
    },
  ) {
    if (!this.row('SELECT 1 FROM run_specs WHERE run=?', run))
      this.exec(
        'INSERT INTO run_specs VALUES(?,?)',
        run,
        JSON.stringify({ ...spec, nodes: undefined }),
      )
    const t: Task = {
      id: id(),
      run,
      node,
      phase: 'queued',
      spec,
      createdAt: Date.now(),
      epoch: 0,
      tries: 0,
      floor: 0,
      upgrades: 0,
      parent,
      pinned,
      pinIdentity,
      ...(resumeSnap ?? {}),
    }
    this.persist(t, t.phase, undefined, true)
    return t
  }
  submit(spec: Submit, router: Router, caller?: PersistedCaller) {
    return this.tx(() =>
      this.once('run:' + spec.key, spec, () => {
        const repo = requireGrant(router.cfg, spec.repo, spec.access)
        const nodes = compile(spec, router.cfg.maxNodes)
        const hasRo = nodes.some((n) => n.access !== 'rw')
        const hasRw = nodes.some((n) => n.access === 'rw')
        const savedRoVer = this._pendingRoVersion
        const savedRwVer = this._pendingRwVersion
        const savedRoDelta = this._pendingDelta.ro
        const savedRwDelta = this._pendingDelta.rw
        const run = id()
        const now = Date.now()
        this.exec('INSERT INTO runs(id,epoch,created,access) VALUES(?,1,?,?)', run, now, spec.access)
        this.exec(
          'INSERT INTO run_callers(run,req_key,repo_path,session,via,client,client_version,caller_cwd,caller_pid,caller_ppid,conversation_id,pane_id,remote,created) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
          run,
          caller?.reqKey ?? spec.key,
          repo.path,
          caller?.session ?? null,
          caller?.via ?? null,
          caller?.client ?? null,
          caller?.clientVersion ?? null,
          caller?.cwd ?? null,
          caller?.pid ?? null,
          caller?.ppid ?? null,
          caller?.conversationId ?? null,
          caller?.paneId ?? null,
          caller?.remote ? 1 : 0,
          now,
        )
        let resumeSnap:
          | {
              resumeFrom: string
              resumeSession: string
              resumeSource: string
              resumeUsage?: Record<string, number>
            }
          | undefined
        if (spec.resume) {
          const prior = this.task(spec.resume)
          const priorJob = prior.ref ? this.job(prior.ref) : undefined
          const resumeSource = prior.prev ?? priorJob?.source
          const archiveReady =
            Boolean(prior.ref) &&
            (prior.archiveState === 'ready' || prior.resumable === true) &&
            existsSync(join(dir(prior.ref!), 'native-session'))
          check(
            spec.workflow === 'single' &&
              spec.access === 'ro' &&
              good(prior) &&
              prior.node.deps.length === 0 &&
              prior.spec.repo === spec.repo &&
              prior.session &&
              prior.work?.path === repo.path &&
              prior.ref &&
              priorJob &&
              resumeSource &&
              securityFingerprint(priorJob.repo, priorJob.endpoint, false) ===
                securityFingerprint(repo, priorJob.endpoint, false) &&
              nodes.length === 1 &&
              nodes[0].role === prior.node.role &&
              nodes[0].access === 'ro' &&
              !prior.work?.writer,
            'Resume requires single read-only workflow with same repository, role and completed read-only task',
          )
          check(
            archiveReady,
            'SESSION_ARCHIVE_UNAVAILABLE: native session archive is not ready or failed',
          )
          resumeSnap = {
            resumeFrom: prior.ref!,
            resumeSession: prior.session!,
            resumeSource: resumeSource!,
            ...(prior.usage && prior.usageReliable !== false ? { resumeUsage: prior.usage } : {}),
          }
        }
        const tasks = nodes.map((n) => {
          const model = n.model ?? spec.model
          const rawCandidates = router.candidates(
            spec,
            n.role,
            0,
            0,
            undefined,
            model,
            undefined,
            n.access,
          )
          const validCandidates = validateNodeGeminiCandidates(
            n,
            nodes,
            Boolean(spec.resume),
            rawCandidates,
            router.cfg.sources,
            model,
          )
          check(
            validCandidates.length,
            explainIncompatibility(router.cfg, spec, n.role, model, n.access) ||
              'No authorized route for ' + n.role,
          )
          const target =
            model && Object.hasOwn(router.cfg.sources, model)
              ? router.cfg.sources[model]
              : undefined
          return this.create(
            run,
            spec,
            n,
            undefined,
            !!target,
            target ? securityFingerprint(repo, target, n.access === 'rw') : undefined,
            resumeSnap,
          )
        })
        // A newly submitted writer-only run cannot affect existing reader runs (and vice versa),
        // so restore BOTH the unaffected class's pending cache version AND its outstanding delta
        // to preserve incremental removal/unlock chains across interleaved submissions!
        if (!hasRo) {
          this._pendingRoVersion = savedRoVer
          this._pendingDelta.ro = savedRoDelta
        }
        if (!hasRw) {
          this._pendingRwVersion = savedRwVer
          this._pendingDelta.rw = savedRwDelta
        }
        return { run, epoch: 1, task: tasks[0].id, state: 'queued', seq: this.last(run) }
      }),
    )
  }
  last(run: string): number {
    return this.row('SELECT max(seq) AS seq FROM events WHERE run=?', run)?.seq || 0
  }
  private hasBlockedDepToPropagate(byNode: Map<string, Task>): boolean {
    for (const t of byNode.values()) {
      if ((t.phase !== 'queued' && t.phase !== 'waiting') || !t.node.deps.length) continue
      const deps: Task[] = []
      for (const depId of t.node.deps) {
        const found = byNode.get(depId)
        if (found) deps.push(found)
      }
      if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
        if (
          deps.length === t.node.deps.length &&
          deps.every((d) => finished.includes(d.phase)) &&
          deps.some(
            (d) =>
              !good(d) &&
              !(d.phase === 'failed' && d.reason === 'task') &&
              d.reason !== 'Dependency failed',
          )
        ) {
          return true
        }
        continue
      }
      if (deps.some((d) => finished.includes(d.phase) && !good(d))) return true
    }
    return false
  }
  private propagateBlockedDepsDetailed(runId: string): {
    byNode: Map<string, Task>
    blocked: Task[]
    readyReview?: Task
  } {
    return this.tx(() => {
      const byNode = new Map(this.all(runId).map((d) => [d.node.id, d]))
      const dependents = new Map<string, Task[]>()
      const queue: Task[] = []
      const inQueue = new Set<string>()
      const enqueue = (t: Task) => {
        if (!inQueue.has(t.node.id)) {
          inQueue.add(t.node.id)
          queue.push(t)
        }
      }
      let reviewTask: Task | undefined
      for (const t of byNode.values()) {
        if ((t.phase !== 'queued' && t.phase !== 'waiting') || !t.node.deps.length) continue
        if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
          reviewTask = t
          continue
        }
        let hasFailedDep = false
        for (const depId of t.node.deps) {
          let list = dependents.get(depId)
          if (!list) {
            list = []
            dependents.set(depId, list)
          }
          list.push(t)
          const d = byNode.get(depId)
          if (d && finished.includes(d.phase) && !good(d)) hasFailedDep = true
        }
        if (hasFailedDep) enqueue(t)
      }
      const blocked: Task[] = []
      let bumpRo = false
      let bumpRw = false
      for (let qHead = 0; qHead < queue.length; qHead++) {
        const t = queue[qHead]
        if (t.phase !== 'queued' && t.phase !== 'waiting') continue
        let failedDep = false
        for (const depId of t.node.deps) {
          const d = byNode.get(depId)
          if (d && finished.includes(d.phase) && !good(d)) {
            failedDep = true
            break
          }
        }
        if (!failedDep) continue
        this.persist(t, 'blocked', 'Dependency failed', true)
        byNode.set(t.node.id, t)
        blocked.push(t)
        for (const child of dependents.get(t.node.id) ?? []) {
          if (child.phase === 'queued' || child.phase === 'waiting') {
            if (child.node.access === 'rw') bumpRw = true
            else bumpRo = true
            enqueue(child)
          }
        }
      }
      // Evaluate `coordinator_review` at most ONCE in O(|reviewDeps|) after all worker blocks settle:
      let readyReview: Task | undefined
      if (reviewTask && (reviewTask.phase === 'queued' || reviewTask.phase === 'waiting')) {
        const deps: Task[] = []
        for (const depId of reviewTask.node.deps) {
          const found = byNode.get(depId)
          if (found) deps.push(found)
        }
        const allFinished =
          deps.length === reviewTask.node.deps.length && deps.every((d) => finished.includes(d.phase))
        if (allFinished) {
          if (
            deps.some(
              (d) =>
                !good(d) &&
                !(d.phase === 'failed' && d.reason === 'task') &&
                d.reason !== 'Dependency failed',
            )
          ) {
            this.persist(reviewTask, 'blocked', 'Worker needs operator review', true)
            byNode.set(reviewTask.node.id, reviewTask)
            blocked.push(reviewTask)
          } else {
            readyReview = reviewTask
          }
        } else if (blocked.length > 0) {
          if (reviewTask.node.access === 'rw') bumpRw = true
          else bumpRo = true
        }
      }
      if (bumpRo) {
        this._pendingRoVersion++
        this._pendingDelta.ro = undefined
      }
      if (bumpRw) {
        this._pendingRwVersion++
        this._pendingDelta.rw = undefined
      }
      return { byNode, blocked, readyReview }
    })
  }
  // Atomically propagate transitive dependency failures across BOTH access classes in strict
  // O(V + E) via reverse-dependency adjacency + work queue inside a single BEGIN IMMEDIATE tx.
  // Evaluates `coordinator_review` ONCE after worker propagation finishes (avoiding Θ(V²) revisits!).
  private propagateBlockedDepsAtomic(runId: string): Map<string, Task> {
    return this.propagateBlockedDepsDetailed(runId).byNode
  }
  private ensurePendingClassCache(cls: 'ro' | 'rw'): FairPendingItem[] {
    this.syncExternalPendingVersions()
    const curVer = cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion
    const cached = this._pendingClassCache[cls]
    if (cached && cached.version === curVer) {
      return [...cached.itemsById.values()]
    }
    const dbVersBefore = this.readDbPendingVersions()
    const dbVerBefore = cls === 'ro' ? dbVersBefore.ro : dbVersBefore.rw
    const rows = this.rows(
      `SELECT t.rowid AS seq, t.id, t.run, t.data, rs.spec AS run_spec, r.created AS run_created,
              rc.session, rc.via, rc.client, rc.conversation_id, rc.pane_id,
              rc.caller_ppid, rc.caller_cwd, rc.remote
       FROM tasks t
       CROSS JOIN runs r ON t.run=r.id
       LEFT JOIN run_specs rs ON rs.run=t.run
       LEFT JOIN run_callers rc ON rc.run=t.run
       WHERE t.phase IN ('queued','waiting')
         AND (CASE WHEN json_extract(t.data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)=?
         AND r.paused=0
       ORDER BY t.rowid`,
      cls,
    ) as any[]
    if (cls === 'ro') this._syncedDbRoVer = dbVerBefore
    else this._syncedDbRwVer = dbVerBefore
    if (!rows.length) {
      this._pendingClassCache[cls] = {
        version: curVer,
        dbVersion: dbVerBefore,
        itemsById: new Map(),
      }
      return []
    }
    const specCache = new Map<string, Submit>()
    const decodeCached = (row: any): Task => {
      const parsed = JSON.parse(row.data)
      if (!parsed.spec) {
        let s = specCache.get(row.run)
        if (!s) {
          s = row.run_spec ? JSON.parse(row.run_spec) : undefined
          if (s) specCache.set(row.run, s)
        }
        if (s) parsed.spec = s
      }
      return parsed
    }
    const fairCallerKey = (row: any): string => {
      const locality = row.remote ? 'remote' : 'local'
      if (typeof row.conversation_id === 'string' && row.conversation_id) {
        return `conv:${locality}:${row.client ?? ''}:${row.conversation_id}`
      }
      if (typeof row.pane_id === 'string' && row.pane_id) {
        return `pane:${locality}:${row.pane_id}`
      }
      if (typeof row.caller_ppid === 'number' && row.caller_ppid > 0) {
        return `ppid:${locality}:${row.caller_ppid}:${row.caller_cwd ?? ''}`
      }
      if (typeof row.session === 'string' && row.session) {
        return `sess:${locality}:${row.session}`
      }
      if (typeof row.caller_cwd === 'string' && row.caller_cwd) {
        return `cwd:${locality}:${row.client ?? row.via ?? ''}:${row.caller_cwd}`
      }
      return `legacy:${locality}:${row.via ?? 'unknown'}:${row.client ?? ''}`
    }

    const ready: FairPendingItem[] = []
    const depMaps = new Map<string, Map<string, Task>>()

    for (const row of rows) {
      const t = decodeCached(row)
      if (t.node.deps.length) {
        let byNode = depMaps.get(t.run)
        if (!byNode) {
          byNode = new Map(this.all(t.run).map((d) => [d.node.id, d]))
          if (this.hasBlockedDepToPropagate(byNode)) {
            byNode = this.propagateBlockedDepsAtomic(t.run)
          }
          depMaps.set(t.run, byNode)
        }
        const cur = byNode.get(t.node.id) ?? t
        if (cur.phase !== 'queued' && cur.phase !== 'waiting') continue
        const deps: Task[] = []
        for (const depId of cur.node.deps) {
          const found = byNode.get(depId)
          if (found) deps.push(found)
        }
        if (cur.spec.workflow === 'plan' && cur.node.id === reviewId) {
          if (
            !(deps.length === cur.node.deps.length && deps.every((d) => finished.includes(d.phase)))
          ) {
            continue
          }
        } else if (!deps.every(good)) {
          continue
        }
      }
      ready.push({
        task: t,
        access: t.node.access === 'rw' ? 'rw' : 'ro',
        callerKey: fairCallerKey(row),
        runKey: t.run,
        waitingSince: Number(t.createdAt ?? row.run_created ?? Date.now()),
      })
    }

    // Store dbVerBefore (captured BEFORE reading `rows`) and a Map keyed by task ID so same-class
    // admissions delete in O(|admitted|) instead of O(N) array filtering!
    const itemsById = new Map<string, FairPendingItem>()
    for (const item of ready) itemsById.set(item.task.id, item)
    this._pendingClassCache[cls] = {
      version: cls === 'ro' ? this._pendingRoVersion : this._pendingRwVersion,
      dbVersion: dbVerBefore,
      itemsById,
    }
    this._pendingDelta[cls] = undefined
    return ready
  }
  private collectReadyPending(): FairPendingItem[] {
    const ro = this.ensurePendingClassCache('ro')
    const rw = this.ensurePendingClassCache('rw')
    if (!rw.length) return ro
    if (!ro.length) return rw
    return [...ro, ...rw]
  }
  pendingGroupedByAccess(
    cls: 'ro' | 'rw',
    fair: FairState = createFairState(),
  ): FairCallerGroup[] {
    return groupSingleClass(cls, this.ensurePendingClassCache(cls), fair)
  }
  pendingGroupedByClass(fair: FairState = createFairState()): {
    ro: FairCallerGroup[]
    rw: FairCallerGroup[]
  } {
    return groupPendingByClass(this.collectReadyPending(), fair)
  }
  pendingFairByClass(fair: FairState = createFairState()): {
    ro: FairPendingItem[]
    rw: FairPendingItem[]
  } {
    return orderPendingByClass(this.collectReadyPending(), fair)
  }
  pendingFair(
    fair: FairState = createFairState(),
    opts: { preferReadersFirst?: boolean; now?: number; writerStarveMs?: number } = {},
  ): FairPendingItem[] {
    return orderPendingFair(this.collectReadyPending(), fair, opts)
  }
  usedWriterSlots(): number {
    return Number(
      this.row("SELECT used FROM slot_counts WHERE bucket='writer_slot:'")?.used ?? 0,
    )
  }
  // Authoritative O(path_depth + log N) workspace conflict predicate shared between aging/
  // eligibility probes and transactional `lockWorkspace()`: uses SQLite's PRIMARY KEY B-tree on
  // `leases(k)` for exact match, ancestor prefix lookups, and descendant range seek instead of
  // scanning all historical `path:*` leases across unrelated repositories!
  private findWorkspaceLeaseConflict(taskId: string, w: WorkspaceLease): boolean {
    if (!w.writer) return false
    const paths = [w.path, ...(w.kind === 'copy' ? [w.origin] : [])]
    const nextSepChar = String.fromCharCode(sep.charCodeAt(0) + 1)
    for (const p of paths) {
      // 1. Exact path match (`a === b`):
      if (this.row('SELECT 1 FROM leases WHERE k=? AND holder!=? LIMIT 1', 'path:' + p, taskId)) {
        return true
      }
      // 2. Ancestor path match (`p.startsWith(leasedPath + sep)`):
      for (let idx = p.indexOf(sep); idx !== -1; idx = p.indexOf(sep, idx + 1)) {
        const prefix = p.slice(0, idx)
        if (
          this.row(
            'SELECT 1 FROM leases WHERE k=? AND holder!=? LIMIT 1',
            'path:' + prefix,
            taskId,
          )
        ) {
          return true
        }
      }
      // 3. Descendant path match (`leasedPath.startsWith(p + sep)`):
      const low = 'path:' + p + sep
      const high = 'path:' + p + nextSepChar
      if (
        this.row(
          'SELECT 1 FROM leases WHERE k>=? AND k<? AND holder!=? LIMIT 1',
          low,
          high,
          taskId,
        )
      ) {
        return true
      }
    }
    for (const resource of resources(w)) {
      const holder = this.row('SELECT holder FROM leases WHERE k=?', resource)?.holder
      if (holder && holder !== taskId) return true
    }
    return false
  }
  hasWorkspaceLeaseConflict(t: Task, repo: Repo, failClosedOnMissingRepo = true): boolean {
    if (t.node.access !== 'rw') return false
    if (t.workspaceReleasedAt || this.activeWorkspaceReclaim(t.id)) {
      return failClosedOnMissingRepo
    }
    let w: WorkspaceLease | undefined = t.work
    if (w) {
      if (!w.writer) return failClosedOnMissingRepo
      if (
        w.kind !== 'preparing' &&
        w.path.startsWith(state + sep) &&
        !existsSync(w.path)
      ) {
        return failClosedOnMissingRepo
      }
    } else {
      try {
        const origin = inspect(repo, repo.path, false)
        w = { ...origin, kind: 'preparing', writer: true }
      } catch {
        return failClosedOnMissingRepo
      }
    }
    return this.findWorkspaceLeaseConflict(t.id, w)
  }
  pending() {
    return this.pendingFair().map((item) => item.task)
  }
  health() {
    return this.rows('SELECT * FROM health WHERE until_ms>?', Date.now())
  }
  quota(repo: Repo, e: Endpoint): Quota | undefined {
    const row = this.row('SELECT data FROM quotas WHERE k=?', quotaKey(repo, e))
    return row ? JSON.parse(row.data) : undefined
  }
  updateQuota(repo: Repo, e: Endpoint, q: Quota) {
    const previous = this.quota(repo, e)
    if (previous && previous.observedAt > q.observedAt) return
    this.exec('INSERT OR REPLACE INTO quotas VALUES(?,?)', quotaKey(repo, e), JSON.stringify(q))
  }
  updateLatency(source: string, rawMs: number) {
    if (!Number.isFinite(rawMs) || rawMs <= 0) return
    const sample = Math.min(600000, Math.max(1, rawMs))
    const prev = this.row('SELECT ewma_ms,samples FROM source_latency WHERE k=?', source)
    const ewma = prev ? prev.ewma_ms * 0.75 + sample * 0.25 : sample
    const samples = (prev?.samples ?? 0) + 1
    this.exec(
      'INSERT OR REPLACE INTO source_latency(k,ewma_ms,samples,updated_at) VALUES(?,?,?,?)',
      source,
      ewma,
      samples,
      Date.now(),
    )
  }
  reauthorized(repo: Repo, ep: Endpoint, sampledGen?: string) {
    // R37 P1-06: Execute all reauthorization mutations atomically inside a transaction so SQLite
    // contention can never leave partial state!
    this.tx(() => {
      const account = accountKey(repo, ep)
      const gen = sampledGen ?? generation(repo, ep)
      this.exec(
        'INSERT INTO auth_versions VALUES(?,?,1) ON CONFLICT(account) DO UPDATE SET generation=excluded.generation,epoch=epoch+1',
        account,
        gen,
      )
      this.exec('DELETE FROM auth_exclusions WHERE account=?', account)
      this.exec("UPDATE health SET until_ms=0 WHERE k=? AND fault='auth'", account)
      this.exec('DELETE FROM quotas WHERE k=?', quotaKey(repo, ep))
    })
  }
  receipt(ref: string, amount: number) {
    check(Number.isSafeInteger(amount) && amount >= 0 && amount <= 1e13, 'Invalid microUSD amount')
    return this.tx(() => {
      const prev = this.row('SELECT amount FROM receipts WHERE attempt=?', ref)
      if (prev) {
        check(prev.amount === amount, 'Receipt already posted')
        return { ref, amount }
      }
      const row = this.row('SELECT * FROM charges WHERE attempt=?', ref)
      check(row && row.method !== 'units', 'Priced attempt required')
      this.exec('INSERT INTO receipts VALUES(?,?,?,?)', ref, amount, row.amount, Date.now())
      const wasUnsettled =
        row.method !== 'receipt' && (row.method === 'unconfirmed' || row.amount > row.reserve)
      const provDec = wasUnsettled ? row.amount : 0
      for (const b of this.rows("SELECT k FROM reserved WHERE attempt=? AND k LIKE 'usd:%'", ref)) {
        this.exec(
          'UPDATE funds SET spent=spent+?,provisional=max(0,provisional-?) WHERE k=?',
          amount - row.amount,
          provDec,
          b.k,
        )
      }
      this.exec("UPDATE charges SET method='receipt',amount=? WHERE attempt=?", amount, ref)
      if (
        !this.row(
          "SELECT 1 FROM charges WHERE source=? AND method!='receipt' AND (method='unconfirmed' OR amount>reserve)",
          row.source,
        )
      )
        this.exec("DELETE FROM health WHERE k=? AND fault='cost_review'", 'e:' + row.source)
      return { ref, amount }
    })
  }
  balances() {
    return {
      unsettled: this.rows(
        "SELECT attempt,source,amount,method FROM charges WHERE method!='receipt' AND (method='unconfirmed' OR amount>reserve) ORDER BY at DESC LIMIT 25",
      ),
      daily: this.rows(
        'SELECT * FROM funds WHERE k IN (?,?)',
        'day:' + today(),
        'usd:day:' + today(),
      ),
      metering: this.rows(
        'SELECT source,method,count(*) attempts,sum(amount) microUsd FROM charges WHERE at>=? GROUP BY source,method',
        Date.parse(today() + 'T00:00:00Z'),
      ),
    }
  }
  settle(job: Job, out: Outcome) {
    const e = job.endpoint
    const bill = charge(e, out)
    this.exec(
      'INSERT INTO charges VALUES(?,?,?,?,?,?,?)',
      job.attempt,
      job.source,
      bill.method,
      bill.amount,
      e.pricing?.reserve ?? 0,
      JSON.stringify(out.usage ?? {}),
      Date.now(),
    )
    if (out.warm) this.event(this.task(job.task), 'warm_turn', job.source)
    const isUnsettled = Boolean(
      e.pricing && (bill.method === 'unconfirmed' || bill.amount > e.pricing.reserve),
    )
    for (const row of this.rows('SELECT * FROM reserved WHERE attempt=?', job.attempt)) {
      const provDelta = isUnsettled && row.k.startsWith('usd:') ? bill.amount : 0
      this.exec(
        'UPDATE funds SET held=held-?,spent=spent+?,provisional=provisional+? WHERE k=?',
        row.amount,
        row.k.startsWith('usd:') ? bill.amount : row.amount,
        provDelta,
        row.k,
      )
    }
    if (e.pricing && (bill.method === 'unconfirmed' || bill.amount > e.pricing.reserve)) {
      this.exec(
        'INSERT OR REPLACE INTO health VALUES(?,?,?)',
        'e:' + job.source,
        Number.MAX_SAFE_INTEGER,
        'cost_review',
      )
    }
    if (out.quota?.remaining != null) this.updateQuota(job.repo, e, out.quota)
    if (!out.fault && out.timings) {
      const sample = out.timings.ttftMs ?? out.timings.runMs
      if (typeof sample === 'number' && sample > 0) this.updateLatency(job.source, sample)
    }
    this.exec(
      'UPDATE actions SET state=?, detail=?,at=? WHERE attempt=?',
      out.uncertain ? 'uncertain' : out.fault ? 'stopped' : 'completed',
      out.fault ?? '',
      Date.now(),
      job.attempt,
    )
  }
  score(key: string, repo: Repo, e: Endpoint) {
    const q = this.quota(repo, e)
    const stat = this.row(
      "SELECT count(*) as n,coalesce(sum(outcome='completed'),0) AS ok FROM (SELECT outcome FROM attempts WHERE endpoint=? AND closed=1 AND outcome IN ('completed','quota','auth','limit','transport','crash','overload','billing') ORDER BY rowid DESC LIMIT 100)",
      key,
    )
    const lat = this.row('SELECT ewma_ms FROM source_latency WHERE k=?', key)
    const valid =
      q &&
      q.observedAt <= Date.now() &&
      Date.now() - q.observedAt <= (q.origin === 'manual' ? 300000 : 120000) &&
      (!q.resetAt || q.resetAt > Date.now())
    return {
      remaining: valid ? q.remaining : null,
      success: (stat.ok + 1) / (stat.n + 2),
      attempts: stat.n,
      ewmaMs: lat ? Math.round(lat.ewma_ms) : null,
    }
  }
  sourceStats(c: Config) {
    const active = new Map(this.health().map((h) => [h.k, h.fault]))
    return Object.entries(c.repos).flatMap(([repo, r]) =>
      resolvedRepoSources(c, r).map((k) => {
        const e = c.sources[k]
        return {
          repo,
          source: k,
          ...this.score(k, r, e),
          status: !e.enabled
            ? 'disabled'
            : ([accountKey(r, e), 'e:' + k, ...e.groups.map((g) => 'g:' + g)]
                .map((id) => active.get(id))
                .find(Boolean) ?? 'ready'),
        }
      }),
    )
  }
  candidates(t: Task, router: Router) {
    const blacklist = new Set(this.health().map((r) => r.k))
    const scores = new Map<string, ReturnType<Store['score']>>()
    let keys = router.candidates(
      t.spec,
      t.node.role,
      t.floor,
      t.upgrades,
      (k) => {
        if (!scores.has(k))
          scores.set(k, this.score(k, router.cfg.repos[t.spec.repo], router.cfg.sources[k]))
        return scores.get(k)!
      },
      t.node.model ?? t.spec.model,
      t.pinned,
      t.node.access,
    )
    if (keys.some((k) => router.cfg.sources[k]?.engine === 'gemini')) {
      const isResume = Boolean(t.spec.resume)
      const runNodes = t.node.deps.length ? this.all(t.run).map((tk) => tk.node) : [t.node]
      if (
        (t.node.context?.includeWriterDiff &&
          (!nodeHasBindableWriter(t.node, runNodes) || isResume)) ||
        (nodeRequiresGeminiContext(t.node, runNodes, isResume) &&
          !nodeHasGeminiContext(t.node, runNodes, isResume))
      ) {
        keys = keys.filter((k) => router.cfg.sources[k]?.engine !== 'gemini')
      }
    }
    if (t.pinIdentity)
      keys = keys.filter(
        (k) =>
          securityFingerprint(
            router.cfg.repos[t.spec.repo],
            router.cfg.sources[k],
            t.node.access === 'rw',
          ) === t.pinIdentity,
      )
    if (t.prev && (t.switches ?? 0) >= router.cfg.maxSwitches)
      keys = keys.filter((k) => k === t.prev)
    if (t.spec.resume) {
      if (!this.isResumeEligibleTask(t)) return { keys: [], original: 0, allKeys: [] }
      let resumeRef = t.resumeFrom
      let resumeSource = t.resumeSource
      if (!resumeRef || !resumeSource) {
        const resolved = this.resolveLegacyResumeSnapshotInTx(t)
        if (!resolved.ok) return { keys: [], original: 0, allKeys: [] }
        resumeRef = resolved.snap.resumeFrom
        resumeSource = resolved.snap.resumeSource
      }
      const prevJob = this.job(resumeRef)
      keys = keys.filter(
        (k) =>
          k === resumeSource &&
          securityFingerprint(router.cfg.repos[t.spec.repo], router.cfg.sources[k], false) ===
            securityFingerprint(prevJob.repo, prevJob.endpoint, false),
      )
    }
    const allKeys = [...keys]
    const original = allKeys.length
    // R35 P1-03 & P2-07: Isolate generation marker failures per endpoint (even when no
    // `auth_versions` row exists yet!) so one broken marker NEVER disables healthy fallback
    // endpoints OR allows an inaccessible writer/reader route to activate a memory hold!
    const repo = router.cfg.repos[t.spec.repo]
    const genByProfile = new Map<string, { ok: true; gen: string } | { ok: false; err: unknown }>()
    let transientError: unknown
    const filtered: string[] = []
    for (const k of keys) {
      const ep = router.cfg.sources[k],
        account = accountKey(repo, ep)
      if (
        repo.network &&
        [account, account + '/' + k].some((id) => this.window(id, router.cfg).until_ms > Date.now())
      )
        continue
      const pk = profileKey(repo, ep)
      let gRes = genByProfile.get(pk)
      if (!gRes) {
        try {
          gRes = { ok: true, gen: generation(repo, ep) }
        } catch (err) {
          if (isTransientFsError(err)) gRes = { ok: false, err }
          else throw err
        }
        genByProfile.set(pk, gRes)
      }
      if (!gRes.ok) {
        transientError ??= gRes.err
        continue
      }
      const previous = this.row('SELECT generation FROM auth_versions WHERE account=?', account)
      if (!previous) {
        filtered.push(k)
        continue
      }
      const current = gRes.gen
      if (previous.generation !== current) {
        // R36 P1-06: Pass the successfully sampled generation into `reauthorized()` so it never
        // performs a second unisolated filesystem read that could suppress healthy fallback B!
        this.reauthorized(repo, ep, current)
        blacklist.delete(account)
        filtered.push(k)
        continue
      }
      if (
        !this.row(
          'SELECT 1 FROM auth_exclusions WHERE task=? AND account=? AND generation=?',
          t.id,
          account,
          current,
        )
      ) {
        filtered.push(k)
      }
    }
    keys = filtered
    keys = keys.filter(
      (k) =>
        ![
          ...router.cfg.sources[k].groups.map((g) => 'g:' + g),
          'e:' + k,
          accountKey(repo, router.cfg.sources[k]),
        ].some((k) => blacklist.has(k)),
    )
    const now = Date.now()
    keys = keys.filter((k) => {
      const e = router.cfg.sources[k],
        q = this.quota(repo, e)
      if (e.quota === 'passive')
        return (
          !q ||
          q.remaining == null ||
          q.observedAt + 120000 < now ||
          (!!q.resetAt && q.resetAt <= now) ||
          q.remaining > router.cfg.reservePercent
        )
      return quotaUsable(q, now, router.cfg.reservePercent)
    })
    if (keys.length === 0 && transientError) {
      // R36 P2-16: Evaluate irreversible budget exhaustion against authorized routes BEFORE
      // propagating marker unavailability so broken markers never suppress permanent budget blocks!
      if (allKeys.length > 0 && !this.hasAnyRouteWithinBudget(t, router, allKeys, false)) {
        return { keys: [], original, allKeys, hadTransientError: false }
      }
      throw transientError
    }
    return { keys, original, allKeys, hadTransientError: Boolean(transientError) }
  }
  window(key: string, cfg: Config, isAccount = !key.includes('/')): Window {
    const existing = this.row('SELECT * FROM provider_windows WHERE k=?', key) as Window | undefined
    const inFlight = Number(
      this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + key + ':')?.used ?? 0,
    )
    if (!existing) {
      // Upgraded DB with open in-flight job(s) and no persisted provider_windows row: do NOT jump
      // mid-burst to a raised `initialWindow`; stay bounded by open siblings / legacy cap!
      if (inFlight > 0) {
        const burstRow = this.row(
          'SELECT epoch, min_width, absent_legacy FROM provider_window_bursts WHERE k=?',
          key,
        ) as { epoch: number; min_width: number; absent_legacy: number | null } | undefined
        const isDirtyWin = Boolean(
          this.row('SELECT 1 FROM provider_window_dirty WHERE k=?', key),
        )
        const burstMin =
          burstRow && burstRow.epoch === 0 && burstRow.min_width > 0
            ? burstRow.min_width
            : Infinity
        const siblingMin =
          !isDirtyWin && burstRow && burstRow.epoch === 0
            ? Infinity
            : this.minOpenAdmittedWidth(key, isAccount, 0)
        const legacyCap =
          this.hasOpenLegacyOnWindow(key) || (burstRow && burstRow.epoch === 0 && burstRow.absent_legacy)
            ? 4
            : Infinity
        return initialWindow(
          Math.max(1, Math.min(cfg.admission.initialWindow, burstMin, siblingMin, legacyCap)),
        )
      }
      return initialWindow(cfg.admission.initialWindow)
    }
    const srcName = isAccount ? undefined : key.slice(key.indexOf('/') + 1)
    const baseCeiling =
      isAccount || !srcName
        ? cfg.capacity
        : Math.min(cfg.capacity, cfg.sources[srcName]?.limit ?? cfg.capacity)
    // Flush any already-earned deferred growth once the burst has drained (`inFlight === 0`),
    // then reflect raised initialWindow ONLY if it actually widens above the flushed width!
    let effective = existing
    if (
      inFlight === 0 &&
      existing.probing === 0 &&
      Date.now() >= existing.until_ms &&
      existing.successes >= existing.width &&
      !this.hasOpenLegacyOnWindow(key)
    ) {
      effective = this.flushDeferredWindowGrowth(existing, baseCeiling)
    }
    // Safely reflect raised initialWindow config on healthy, never-throttled windows ONLY when
    // zero jobs are currently in flight on this window — preventing mid-flight mixed/legacy jobs
    // from colliding across upgraded widths or losing persisted bounds across daemon restarts.
    const upgradeTarget = Math.min(baseCeiling, cfg.admission.initialWindow)
    if (
      effective.epoch === 0 &&
      effective.probing === 0 &&
      effective.until_ms === 0 &&
      effective.width < upgradeTarget &&
      inFlight === 0
    ) {
      return { ...effective, width: cfg.admission.initialWindow, successes: 0 }
    }
    return effective
  }
  private flushDeferredWindowGrowth(w: Window, ceiling: number): Window {
    let width = w.width
    let successes = w.successes
    while (successes >= width) {
      if (width >= ceiling) {
        // Preserve modulo remainder so ceiling-capped deferred growth matches per-completion
        // feedback() identically regardless of completion order!
        successes = successes % width
        break
      }
      const step = w.epoch === 0 ? Math.max(1, Math.min(8, Math.floor(width / 2))) : 1
      successes -= width
      width = Math.min(ceiling, width + step)
    }
    return width === w.width && successes === w.successes ? w : { ...w, width, successes }
  }
  // Unified burst cleanup & deferred-growth flush called from EVERY attempt lease-release path
  // (`prepareFailed`, `environment_changed`, `CasStatMutated`, `closeAndRefundUnstartedAttemptInTx`,
  // `blockIncompatibleAttempt`, `requeueMismatchedResumeAttempt`, `reconcile`).
  private releaseWindowBurstOnAttemptClose(attemptId: string, job?: Job, cfg?: Config) {
    let resolved = job
    if (!resolved) {
      const outbox = this.row('SELECT job FROM dispatch_outbox WHERE attempt_id=?', attemptId) as
        | { job: string | null }
        | undefined
      if (outbox?.job) {
        try {
          resolved = JSON.parse(outbox.job) as Job
        } catch {}
      }
    }
    if (!resolved?.repo?.network || !resolved.endpoint) return
    const acc = accountKey(resolved.repo, resolved.endpoint)
    const now = Date.now()
    const liveLimit = cfg?.sources[resolved.source]?.limit ?? resolved.endpoint.limit
    const legacyCap = cfg ? Math.min(4, cfg.admission.initialWindow) : 4
    for (const [key, epoch, admittedWidth] of [
      [acc, resolved.providerEpoch, resolved.providerWidth],
      [acc + '/' + resolved.source, resolved.sourceEpoch, resolved.sourceWidth],
    ] as const) {
      const inFlight = Number(
        this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + key + ':')?.used ?? 0,
      )
      const rawRow = this.row('SELECT * FROM provider_windows WHERE k=?', key) as Window | undefined
      const burstRow = this.row(
        'SELECT epoch, min_width, ceiling, hold_upgrade, absent_legacy FROM provider_window_bursts WHERE k=?',
        key,
      ) as
        | {
            epoch: number
            min_width: number
            ceiling: number | null
            hold_upgrade: number | null
            absent_legacy: number | null
          }
        | undefined
      const jobEpoch = epoch ?? 0
      // Stale-epoch abort cannot alter current-epoch burst state or flush deferred growth; avoid
      // scanning open siblings when a previous 429 already advanced `rawRow.epoch`!
      if (rawRow && jobEpoch !== rawRow.epoch) {
        if (inFlight === 0) this.exec('DELETE FROM provider_window_bursts WHERE k=?', key)
        continue
      }
      const hasLegacy = this.hasOpenLegacyOnWindow(key)
      const hadAbsentLegacy =
        rawRow === undefined &&
        (admittedWidth === undefined ||
          hasLegacy ||
          Boolean(burstRow && burstRow.epoch === jobEpoch && burstRow.absent_legacy))

      if (inFlight > 0) {
        // Preserve absent-row legacy cap & burst minimum across pre-dispatch aborts so remaining
        // siblings never lose the burst bound! When `cfg` is unavailable on an absent row, record
        // `absent_legacy = 1` in `provider_window_bursts` WITHOUT prematurely writing width=4 into
        // `provider_windows`, so subsequent completions still apply a lower live `initialWindow`!
        const wasDirty = Boolean(
          this.row('SELECT 1 FROM provider_window_dirty WHERE k=?', key),
        )
        const siblingMin =
          !wasDirty && burstRow && burstRow.epoch === jobEpoch
            ? Infinity
            : this.minOpenAdmittedWidth(key, key === acc, jobEpoch)
        if (wasDirty) this.exec('DELETE FROM provider_window_dirty WHERE k=?', key)
        const effBurstMin = Math.min(
          burstRow && burstRow.epoch === jobEpoch && burstRow.min_width > 0
            ? burstRow.min_width
            : Infinity,
          siblingMin,
          admittedWidth ?? Infinity,
          hadAbsentLegacy ? legacyCap : Infinity,
        )
        if (hadAbsentLegacy && cfg) {
          const absentWidth = Math.max(
            1,
            Math.min(cfg.admission.initialWindow, legacyCap, effBurstMin),
          )
          this.exec(
            'INSERT OR IGNORE INTO provider_windows VALUES(?,?,?,?,?,?)',
            key,
            absentWidth,
            0,
            0,
            0,
            0,
          )
        }
        if (!rawRow || (jobEpoch === rawRow.epoch && !rawRow.probing)) {
          this.exec(
            'INSERT OR REPLACE INTO provider_window_bursts VALUES(?,?,?,?,?,?)',
            key,
            jobEpoch,
            Number.isFinite(effBurstMin) ? effBurstMin : 0,
            burstRow?.ceiling ?? null,
            burstRow?.hold_upgrade ?? 0,
            hadAbsentLegacy && !cfg ? 1 : (burstRow?.absent_legacy ?? 0),
          )
        }
      } else {
        this.exec('DELETE FROM provider_window_bursts WHERE k=?', key)
      }

      if (!rawRow || jobEpoch !== rawRow.epoch || rawRow.probing || now < rawRow.until_ms) continue
      if (rawRow.successes < rawRow.width) continue
      if (hasLegacy) continue
      const baseCeiling = cfg
        ? key === acc
          ? cfg.capacity
          : Math.min(cfg.capacity, liveLimit)
        : burstRow?.ceiling != null && burstRow.ceiling > 0
          ? burstRow.ceiling
          : key === acc
            ? Infinity
            : liveLimit
      const flushed = this.flushDeferredWindowGrowth(rawRow, baseCeiling)
      if (flushed !== rawRow) {
        this.exec(
          'INSERT OR REPLACE INTO provider_windows VALUES(?,?,?,?,?,?)',
          key,
          flushed.width,
          flushed.successes,
          flushed.until_ms,
          flushed.epoch,
          flushed.probing,
        )
      }
    }
  }
  private hasOpenLegacyOnWindow(key: string): boolean {
    return Boolean(
      this.row(
        'SELECT 1 FROM outbox_legacy_windows WHERE bucket=? LIMIT 1',
        'window:' + key + ':',
      ),
    )
  }
  private minOpenAdmittedWidth(key: string, isAccount: boolean, jobEpoch: number): number {
    const field = isAccount ? '$.providerWidth' : '$.sourceWidth'
    const epochField = isAccount ? '$.providerEpoch' : '$.sourceEpoch'
    const r = this.row(
      `SELECT min(CAST(json_extract(o.job, ?) AS INTEGER)) AS w
       FROM leases l
       JOIN dispatch_outbox o ON o.attempt_id = l.holder
       WHERE l.bucket = ?
         AND o.state != 'closed'
         AND json_extract(o.job, ?) IS NOT NULL
         AND coalesce(CAST(json_extract(o.job, ?) AS INTEGER), 0) = ?`,
      field,
      'window:' + key + ':',
      field,
      epochField,
      jobEpoch,
    ) as { w: number | null } | undefined
    return r?.w != null && Number.isFinite(r.w) && r.w > 0 ? r.w : Infinity
  }
  private updateWindows(job: Job, result: Outcome, cfg: Config) {
    if (!job.repo.network) return
    if (result.localBackpressure) return
    const acc = accountKey(job.repo, job.endpoint)
    const limited = result.fault === 'limit' || result.fault === 'overload'
    const now = Date.now()
    for (const [key, epoch, admittedWidth] of [
      [acc, job.providerEpoch, job.providerWidth],
      [acc + '/' + job.source, job.sourceEpoch, job.sourceWidth],
    ] as const) {
      const rawRow = this.row('SELECT * FROM provider_windows WHERE k=?', key) as Window | undefined
      const burstRow = this.row(
        'SELECT epoch, min_width, ceiling, hold_upgrade, absent_legacy FROM provider_window_bursts WHERE k=?',
        key,
      ) as
        | {
            epoch: number
            min_width: number
            ceiling: number | null
            hold_upgrade: number | null
            absent_legacy: number | null
          }
        | undefined
      const jobEpoch = epoch ?? 0
      const legacyCap = Math.min(4, cfg.admission.initialWindow)
      const inFlight = Number(
        this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + key + ':')?.used ?? 0,
      )
      const liveLimit = cfg.sources[job.source]?.limit ?? job.endpoint.limit
      const baseCeiling = key === acc ? cfg.capacity : Math.min(cfg.capacity, liveLimit)
      // Stale-epoch completion after a prior 429 already advanced `rawRow.epoch` and deleted the
      // old burst row: never scan remaining open siblings! Still invoke `feedback()` on late 429s
      // so Retry-After cooldown extensions remain binding.
      if (rawRow && jobEpoch !== rawRow.epoch) {
        if (limited) {
          const w = feedback(rawRow, result, jobEpoch, now, baseCeiling, admittedWidth)
          if (w !== rawRow) {
            this.exec(
              'INSERT OR REPLACE INTO provider_windows VALUES(?,?,?,?,?,?)',
              key,
              w.width,
              w.successes,
              w.until_ms,
              w.epoch,
              w.probing,
            )
          }
        }
        if (inFlight === 0) {
          this.exec('DELETE FROM provider_window_bursts WHERE k=?', key)
          this.exec('DELETE FROM provider_window_dirty WHERE k=?', key)
        }
        continue
      }
      const hasLegacy = this.hasOpenLegacyOnWindow(key)
      const hadAbsentLegacy =
        rawRow === undefined &&
        (hasLegacy || Boolean(burstRow && burstRow.epoch === jobEpoch && burstRow.absent_legacy))
      const wasDirty = Boolean(this.row('SELECT 1 FROM provider_window_dirty WHERE k=?', key))
      const siblingMin =
        inFlight === 0 || (!wasDirty && burstRow && burstRow.epoch === jobEpoch)
          ? Infinity
          : this.minOpenAdmittedWidth(key, key === acc, jobEpoch)
      if (wasDirty) {
        if (inFlight > 0 && burstRow && burstRow.epoch === jobEpoch) {
          const prevMin = burstRow.min_width > 0 ? burstRow.min_width : Infinity
          const mergedMin = Math.min(prevMin, siblingMin)
          this.exec(
            'UPDATE provider_window_bursts SET min_width=? WHERE k=? AND epoch=?',
            Number.isFinite(mergedMin) ? mergedMin : 0,
            key,
            jobEpoch,
          )
        }
        this.exec('DELETE FROM provider_window_dirty WHERE k=?', key)
      }
      const burstMinForEpoch = Math.min(
        burstRow && burstRow.epoch === jobEpoch && burstRow.min_width > 0
          ? burstRow.min_width
          : Infinity,
        siblingMin,
        admittedWidth ?? Infinity,
        hadAbsentLegacy ? legacyCap : Infinity,
      )

      if (admittedWidth === undefined) {
        // Legacy open job missing admittedWidth:
        // - Bound absent-row initializer by BOTH legacyCap AND open sibling minimum (so M@2 + L
        //   diverges neither on 429 nor on verified success!).
        // - Never directly widen from a legacy job; only clear probing on verified success OR
        //   flush already-earned deferred modern successes once the last legacy sibling closes.
        // - On throttle: bound by BOTH persisted/legacy base AND the burst's minimum admitted
        //   width (surviving even after modern siblings finish and close their leases!).
        const absentLegacyBase = Math.max(1, Math.min(legacyCap, burstMinForEpoch))
        const prev = rawRow ?? initialWindow(absentLegacyBase)
        if (!limited) {
          let w = prev
          if (jobEpoch === prev.epoch) {
            if (!result.fault && result.verified && !result.uncertain && prev.probing) {
              w = { ...prev, successes: 0, until_ms: 0, probing: 0 }
            } else if (
              !prev.probing &&
              !hasLegacy &&
              now >= prev.until_ms &&
              prev.successes >= prev.width
            ) {
              w = this.flushDeferredWindowGrowth(prev, baseCeiling)
            }
          }
          if (w !== prev || (rawRow === undefined && inFlight > 0)) {
            this.exec(
              'INSERT OR REPLACE INTO provider_windows VALUES(?,?,?,?,?,?)',
              key,
              w.width,
              w.successes,
              w.until_ms,
              w.epoch,
              w.probing,
            )
          }
          if (inFlight === 0 || (prev.probing && !w.probing)) {
            this.exec('DELETE FROM provider_window_bursts WHERE k=?', key)
          } else if (jobEpoch === prev.epoch && !w.probing) {
            const effBurstMin = Math.min(
              burstMinForEpoch,
              rawRow === undefined ? legacyCap : Infinity,
            )
            // R28 P2-05: Store `min_width = 0` when no open modern admitted widths exist so
            // HEAD-era legacy bursts draining on a persisted window scan remaining siblings at
            // most ONCE instead of Θ(N^2) times!
            const storedMin = Number.isFinite(effBurstMin) ? effBurstMin : 0
            const heldUpgrade = w.epoch === 0 && w.width < cfg.admission.initialWindow ? 1 : 0
            this.exec(
              'INSERT OR REPLACE INTO provider_window_bursts VALUES(?,?,?,?,?,?)',
              key,
              jobEpoch,
              storedMin,
              baseCeiling,
              heldUpgrade,
              0,
            )
          }
          continue
        }
        const baseWidth = rawRow ? rawRow.width : absentLegacyBase
        const effectiveAdmittedWidth = Math.min(baseWidth, burstMinForEpoch)
        const w = feedback(prev, result, jobEpoch, now, baseCeiling, effectiveAdmittedWidth)
        if (w !== prev) {
          this.exec(
            'INSERT OR REPLACE INTO provider_windows VALUES(?,?,?,?,?,?)',
            key,
            w.width,
            w.successes,
            w.until_ms,
            w.epoch,
            w.probing,
          )
        }
        if (inFlight === 0 || w.epoch !== prev.epoch) {
          this.exec('DELETE FROM provider_window_bursts WHERE k=?', key)
        }
        continue
      }

      // Modern job with explicit admittedWidth:
      // - Keep persisted rows un-upgraded inside updateWindows (clean initialWindow upgrades
      //   happen at window()/admit() when inFlight===0).
      // - When absent (`rawRow === undefined`), bound initializer by `burstMinForEpoch` (including
      //   open siblings AND any config-free absent-legacy abort!) so M@8, M@2, and L converge in
      //   all 6 completion permutations!
      // - While an open legacy job or pre-upgrade burst (`prev.width < initialWindow`) is still
      //   draining, accumulate `successes` WITHOUT widening or resetting `successes`, then flush
      //   commutatively once the guard clears — making modern+legacy completions order-independent!
      // - On 429, bound halving by `burstMinForEpoch` so modern-only mixed-width 429s converge!
      const prev =
        rawRow ??
        initialWindow(
          Math.max(
            1,
            Math.min(
              admittedWidth,
              burstMinForEpoch,
              cfg.admission.initialWindow,
              hadAbsentLegacy ? legacyCap : Infinity,
            ),
          ),
        )
      const holdGrowth = !limited && hasLegacy
      let w: Window = prev
      if (limited) {
        const effectiveAdmittedWidth = Math.min(admittedWidth, burstMinForEpoch)
        w = feedback(prev, result, jobEpoch, now, baseCeiling, effectiveAdmittedWidth)
      } else if (jobEpoch === prev.epoch) {
        if (!result.fault && result.verified && !result.uncertain && now >= prev.until_ms) {
          if (prev.probing) {
            w = { ...prev, probing: 0, until_ms: 0, successes: 0 }
          } else if (holdGrowth) {
            w = { ...prev, successes: prev.successes + 1 }
          } else {
            w = this.flushDeferredWindowGrowth(
              { ...prev, successes: prev.successes + 1 },
              baseCeiling,
            )
          }
        } else if (!holdGrowth && !prev.probing && now >= prev.until_ms && prev.successes >= prev.width) {
          w = this.flushDeferredWindowGrowth(prev, baseCeiling)
        }
      }
      if (w !== prev) {
        this.exec(
          'INSERT OR REPLACE INTO provider_windows VALUES(?,?,?,?,?,?)',
          key,
          w.width,
          w.successes,
          w.until_ms,
          w.epoch,
          w.probing,
        )
      }
      if (inFlight === 0 || w.epoch !== prev.epoch || (prev.probing && !w.probing)) {
        this.exec('DELETE FROM provider_window_bursts WHERE k=?', key)
      } else if (jobEpoch === prev.epoch && !w.probing && Number.isFinite(burstMinForEpoch)) {
        this.exec(
          'INSERT OR REPLACE INTO provider_window_bursts VALUES(?,?,?,?,?,?)',
          key,
          jobEpoch,
          burstMinForEpoch,
          baseCeiling,
          0,
          hadAbsentLegacy && rawRow === undefined && w === prev ? 1 : 0,
        )
      }
    }
  }
  private reserveSlot(prefix: string, count: number, holder: string) {
    if (
      count < 1 ||
      !this.exec(
        'INSERT INTO slot_counts VALUES(?,1) ON CONFLICT(bucket) DO UPDATE SET used=used+1 WHERE used<?',
        prefix,
        count,
      ).changes
    )
      throw new Busy()
    this.exec('INSERT INTO leases(k,holder,bucket) VALUES(?,?,?)', prefix + holder, holder, prefix)
  }
  private lockWorkspace(t: Task, w: WorkspaceLease) {
    if (!w.writer) return
    if (this.findWorkspaceLeaseConflict(t.id, w)) throw new Busy()
    for (const resource of resources(w)) {
      this.exec('INSERT OR IGNORE INTO leases(k,holder) VALUES(?,?)', resource, t.id)
      if (this.row('SELECT holder FROM leases WHERE k=?', resource).holder !== t.id)
        throw new Busy()
    }
  }
  // R35 P1-05 & R38 P1-01: Persist physical workspace ownership (`t.work`) and leases immediately
  // after `allocate()` completes (while keeping `dispatch_outbox.state = 'preparing'`), including
  // for matching blocked preparing attempts left open by deferred ownership recovery!
  recordAllocatedWorkspace(j: Job, w: WorkspaceLease): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (
        j.workspace.kind !== 'preparing' ||
        !w.writer ||
        w.kind === 'preparing' ||
        t.ref !== j.attempt ||
        (!active(t) && t.phase !== 'blocked')
      ) {
        return false
      }
      const outbox = this.row(
        "SELECT 1 FROM dispatch_outbox WHERE attempt_id=? AND state='preparing'",
        j.attempt,
      )
      if (!outbox) return false
      if (t.work && stable(t.work) === stable(w)) return true
      if (active(t)) {
        this.release(t)
        this.lockWorkspace(t, w)
      }
      t.work = w
      this.statement('UPDATE tasks SET data=? WHERE id=?').run(
        JSON.stringify({ ...t, spec: undefined }),
        t.id,
      )
      return true
    })
  }
  prepared(j: Job, w: WorkspaceLease, facts?: RepoFacts) {
    this.tx(() => {
      const t = this.task(j.task)
      check(
        j.workspace.kind === 'preparing' &&
          w.writer &&
          w.kind !== 'preparing' &&
          t.ref === j.attempt &&
          active(t) &&
          (!t.work || stable(t.work) === stable(w)),
        'Stale preparation',
      )
      const effectiveFacts = facts ?? j.facts
      if (effectiveFacts) {
        if (effectiveFacts.writerKind) {
          check(
            effectiveFacts.writerKind === w.kind,
            'WRITER_FACTS_KIND_MISMATCH: writer facts do not match allocated workspace kind',
          )
        }
        check(
          !(w.kind === 'copy' && effectiveFacts.scopedVerify),
          'COPY_WRITER_SCOPED_VERIFY_FORBIDDEN: copy writers require full verification',
        )
      }
      this.release(t)
      this.lockWorkspace(t, w)
      check(
        this.statement(
          "UPDATE dispatch_outbox SET state='pending',job=? WHERE attempt_id=? AND state='preparing'",
        ).run(
          JSON.stringify({
            ...j,
            workspace: w,
            unlaunchedBaseline: true,
            ...(effectiveFacts ? { facts: effectiveFacts } : {}),
          }),
          j.attempt,
        ).changes,
        'Preparation already closed',
      )
      t.work = w
      this.persistNonPending(t, t.phase === 'cancelling' ? 'cancelling' : 'running')
    })
  }
  // R50 P1-03 & R51 P1-03: Determine whether a writer task has NEVER had a launched attempt
  // (including proven-unstarted `resume_incompatible` blocks!).
  isUnlaunchedWriterTask(taskId: string): boolean {
    return !this.row(
      `SELECT 1 FROM attempts
       WHERE task=?
         AND closed=1
         AND outcome NOT IN ('prepare','prepare_failed','environment_changed','local_backpressure','host_unstarted','resume_binding_mismatch','resume_incompatible')
       LIMIT 1`,
      taskId,
    )
  }
  // R36 P1-04 & R50 P1-03: Persist refreshed facts (and optional `unlaunchedBaseline` upgrade)
  // onto a still-pending outbox job when restart recovery revalidates a proven-unstarted writer!
  updatePendingJobFacts(j: Job, facts?: RepoFacts, unlaunchedBaseline?: boolean): boolean {
    return this.tx(() => {
      const row = this.row(
        "SELECT job FROM dispatch_outbox WHERE attempt_id=? AND state='pending'",
        j.attempt,
      ) as { job: string } | undefined
      if (!row) return false
      let stored: Job
      try {
        stored = JSON.parse(row.job) as Job
      } catch {
        return false
      }
      return (
        this.statement("UPDATE dispatch_outbox SET job=? WHERE attempt_id=? AND state='pending'")
          .run(
            JSON.stringify({
              ...stored,
              ...(facts ? { facts } : {}),
              ...(unlaunchedBaseline ? { unlaunchedBaseline: true } : {}),
            }),
            j.attempt,
          ).changes === 1
      )
    })
  }
  admit(
    batch: { task: string; work: WorkspaceLease; facts?: RepoFacts }[],
    router: Router,
    gate?: Admission,
    maxAdmit?: number,
  ) {
    const cfg = router.cfg
    const limit = Math.min(cfg.capacity, maxAdmit ?? cfg.capacity)
    this._lastAdmitHadTransientError = false
    this._lastAdmitTransientClasses = { ro: false, rw: false }
    return this.tx(() => {
      let hadRoTransientError = false
      let hadRwTransientError = false
      // Capture per-class pending_versions right after BEGIN IMMEDIATE (before any writes in this
      // tx): if another connection modified pending tasks/runs after our cache was built, we MUST
      // NOT validate or incrementally mutate that stale cache (while unrelated CAS commits stay hot!).
      const dbVersAtTxStart = this.readDbPendingVersions()
      const startRoVer = this._pendingRoVersion
      const startRwVer = this._pendingRwVersion
      const txSpecCache = new Map<string, Submit>()
      const txDepCache = new Map<string, Task | null>()
      const txDomainHosts: SweepDomainHostCache = new Map()
      let txGateEpoch = 0
      const seedsToPropagateByRun = new Map<string, { spec: Submit; seeds: Set<string> }>()
      const queueSeedPropagation = (t: Task) => {
        if (!this.needsImmediateBlockPropagationInTx(t)) return
        let entry = seedsToPropagateByRun.get(t.run)
        if (!entry) {
          entry = { spec: t.spec, seeds: new Set() }
          seedsToPropagateByRun.set(t.run, entry)
        }
        entry.seeds.add(t.node.id)
      }
      const admitNow = Date.now()
      const result: Job[] = []
      for (const item of batch) {
        if (result.length >= limit) break
        const t = this.taskWithSpec(item.task, txSpecCache)
        if (
          !['queued', 'waiting'].includes(t.phase) ||
          (t.preClaimNotBefore ?? 0) > admitNow ||
          this.row('SELECT paused FROM runs WHERE id=?', t.run).paused
        )
          continue
        // Revalidate dependency readiness transactionally inside BEGIN IMMEDIATE using targeted
        // O(|deps| * log N) lookups (reused for evidence & depSnapshots!), so a concurrent retry
        // can NEVER admit a coordinator review against a re-queued worker and 100-reader graphs
        // avoid quadratic full-run decodes!
        let deps: Task[] = []
        if (t.node.deps.length) {
          deps = this.depTasks(t.run, t.node.deps, { spec: t.spec, cache: txDepCache })
          if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
            if (
              !(deps.length === t.node.deps.length && deps.every((d) => finished.includes(d.phase)))
            ) {
              continue
            }
            if (
              deps.some(
                (d) =>
                  !good(d) &&
                  !(d.phase === 'failed' && d.reason === 'task') &&
                  d.reason !== 'Dependency failed',
              )
            ) {
              this.persist(t, 'blocked', 'Worker needs operator review')
              txDepCache.delete(t.run + '\0' + t.node.id)
              continue
            }
          } else {
            if (deps.some((d) => finished.includes(d.phase) && !good(d))) {
              this.persist(t, 'blocked', 'Dependency failed')
              txDepCache.delete(t.run + '\0' + t.node.id)
              continue
            }
            if (!(deps.length === t.node.deps.length && deps.every(good))) {
              continue
            }
          }
        }
        const repo = cfg.repos[t.spec.repo]
        if (
          !repo ||
          (t.node.access === 'rw' && (!repo.write || !item.work.writer)) ||
          (t.node.access === 'ro' && item.work.writer)
        ) {
          this.persist(t, 'blocked', 'Policy changed')
          continue
        }
        // R21 P1-01, R22 P1-02/P1-03 & R26 P1-02: Transactionally validate BOTH the proposed
        // `item.work` AND any persisted `t.work` against the current writer dependency set
        // (including filesystem `identity` and `originKind`!), and bind `expectedWriter` so
        // pre- and post-execution verification enforces the writer's verified checkpoint digest!
        let boundExpectedWriter: { workspace: WorkspaceLease; digest: string } | undefined
        if (t.node.access === 'ro' && item.work.kind === 'reader' && deps.length > 0 && !t.spec.resume) {
          const writerDeps = deps.filter((d) => d.work?.writer)
          const expectedWriter = writerDeps.length === 1 ? writerDeps[0] : undefined
          if (expectedWriter?.work) {
            if (expectedWriter.work.kind !== 'preparing' && expectedWriter.expected) {
              boundExpectedWriter = {
                workspace: expectedWriter.work,
                digest: expectedWriter.expected,
              }
            }
            const expectedOriginKind = expectedWriter.work.kind === 'copy' ? 'copy' : 'git'
            if (
              item.work.path === expectedWriter.work.path &&
              item.work.identity !== expectedWriter.work.identity
            ) {
              this.persist(
                t,
                'blocked',
                'WRITER_WORKSPACE_REPLACED: dependent writer workspace identity changed',
              )
              continue
            }
            const itemMismatch =
              item.work.path !== expectedWriter.work.path ||
              item.work.identity !== expectedWriter.work.identity ||
              (item.work.sourceTask !== undefined && item.work.sourceTask !== expectedWriter.id) ||
              (item.work.originKind !== undefined && item.work.originKind !== expectedOriginKind)
            if (itemMismatch) {
              if (t.work) {
                t.work = undefined
                this.statement('UPDATE tasks SET data=? WHERE id=?').run(
                  JSON.stringify({ ...t, spec: undefined }),
                  t.id,
                )
                this._pendingRoVersion++
                this._pendingClassCache.ro = undefined
                this._pendingDelta.ro = undefined
              }
              continue
            }
            if (
              t.work &&
              t.work.kind === 'reader' &&
              (t.work.path !== expectedWriter.work.path ||
                t.work.identity !== expectedWriter.work.identity ||
                (t.work.sourceTask !== undefined && t.work.sourceTask !== expectedWriter.id) ||
                (t.work.originKind !== undefined && t.work.originKind !== expectedOriginKind))
            ) {
              t.work = undefined
            }
          } else {
            const itemMismatch =
              item.work.path !== repo.path ||
              item.work.sourceTask !== undefined ||
              (item.work.originKind !== undefined && item.work.originKind !== 'repo')
            if (itemMismatch) {
              if (t.work) {
                t.work = undefined
                this.statement('UPDATE tasks SET data=? WHERE id=?').run(
                  JSON.stringify({ ...t, spec: undefined }),
                  t.id,
                )
                this._pendingRoVersion++
                this._pendingClassCache.ro = undefined
                this._pendingDelta.ro = undefined
              }
              continue
            }
            if (
              t.work &&
              t.work.kind === 'reader' &&
              (t.work.path !== repo.path ||
                t.work.sourceTask !== undefined ||
                (t.work.originKind !== undefined && t.work.originKind !== 'repo'))
            ) {
              t.work = undefined
            }
          }
        }
        // P1-06, R40 P2-07 & R41 P2-07: Isolate transient lookup errors on a retained writer
        // workspace to THAT task alone (setting `hadRwTransientError = true` and continuing) so
        // unrelated healthy admissions in the same batch are NEVER rolled back!
        if (t.node.access === 'rw') {
          const activeRec = this.activeWorkspaceReclaim(t.id)
          let managedMissing = false
          if (item.work.kind !== 'preparing' && item.work.path.startsWith(state + sep)) {
            try {
              managedMissing = !probeFileExistsStrict(item.work.path)
            } catch (e) {
              if (isTransientFsError(e)) {
                hadRwTransientError = true
                continue
              }
              throw e
            }
          }
          if (t.workspaceReleasedAt || activeRec || managedMissing) {
            this.persist(
              t,
              'blocked',
              t.workspaceReleasedAt
                ? 'Workspace was reclaimed by GC'
                : activeRec
                  ? 'Workspace is currently in GC state (' + activeRec.state + ')'
                  : 'Workspace directory missing before admission',
            )
            continue
          }
        }
        // Round 19 P1-01 & P1-02: Re-enforce single read-only resume eligibility AND immutable
        // resume snapshot binding at admission (covering any pre-upgrade historical DB records!).
        if (t.spec.resume) {
          if (!this.isResumeEligibleTask(t, item.work.writer)) {
            this.persist(
              t,
              'blocked',
              'RESUME_INCOMPATIBLE: resume requires single read-only workflow',
            )
            continue
          }
          if (!t.resumeFrom || !t.resumeSession || !t.resumeSource) {
            const resolved = this.resolveLegacyResumeSnapshotInTx(t)
            if (!resolved.ok) {
              this.persist(t, 'blocked', resolved.reason)
              continue
            }
            Object.assign(t, resolved.snap)
            this.exec(
              'UPDATE tasks SET data=? WHERE id=?',
              JSON.stringify({ ...t, spec: undefined }),
              t.id,
            )
          }
          // Round 20 P2-01 & R55 P1-05: Validate resolved archive availability inside admission
          // BEFORE reserving slots/leases/budget, isolating transient lookup errors per task so
          // one inaccessible resume archive NEVER rolls back unrelated healthy admissions!
          let archiveReady = false
          try {
            archiveReady = this.isResumeArchiveReady(t)
          } catch (e) {
            if (isTransientFsError(e) || isTransientDbError(e)) {
              if (item.work.writer) hadRwTransientError = true
              else hadRoTransientError = true
              continue
            }
            throw e
          }
          if (!archiveReady) {
            this.persist(
              t,
              'blocked',
              'SESSION_ARCHIVE_UNAVAILABLE: native session archive is not ready or failed',
            )
            continue
          }
        }
        const facts = item.facts
        let route
        try {
          route = this.candidates(t, router)
        } catch (e) {
          if (isTransientFsError(e) || isTransientDbError(e)) {
            if (item.work.writer) hadRwTransientError = true
            else hadRoTransientError = true
            continue
          }
          this.persist(t, 'blocked', 'Invalid route')
          continue
        }
        if (!route.original) {
          this.persist(t, 'blocked', 'No authorized route')
          continue
        }
        // Recheck inside BEGIN IMMEDIATE before changing queue state or reserving resources.
        if (
          (t.resumeSession || t.session) &&
          route.allKeys.some((key) => cfg.sources[key].engine === 'gemini') &&
          [t.resumeSession, t.session].some((sid) => sid && this.geminiSessionInReconcile(sid))
        ) {
          route.keys = route.keys.filter((key) => cfg.sources[key].engine !== 'gemini')
          if (!route.keys.length) continue
        }
        if (
          route.allKeys.length > 0 &&
          !this.hasAnyRouteWithinBudget(t, router, route.allKeys, false)
        ) {
          this.persist(t, 'blocked', 'Budget exhausted', true)
          txDepCache.delete(t.run + '\0' + t.node.id)
          queueSeedPropagation(t)
          continue
        }
        if (!route.keys.length) {
          if (t.phase !== 'waiting') this.persist(t, 'waiting', 'Capacity cooldown')
          continue
        }
        let budgetFailures = 0
        let admittedThisTask = false
        let taskTransientError = false
        for (const key of route.keys) {
          const e = cfg.sources[key],
            attempt = id()
          const preSavepointRoVer = this._pendingRoVersion
          const preSavepointRwVer = this._pendingRwVersion
          this.db.exec('SAVEPOINT admit')
          try {
            this.reserveSlot('slot:', cfg.capacity, attempt)
            if (item.work.writer) this.reserveSlot('writer_slot:', writerSlotLimit(cfg), attempt)
            this.reserveSlot('endpoint:' + key + ':', e.limit, attempt)
            const acc = accountKey(repo, e)
            const accountWindow = this.window(acc, cfg, true),
              sourceWindow = this.window(acc + '/' + key, cfg, false)
            if (repo.network) {
              for (const [k, win] of [
                [acc, accountWindow],
                [acc + '/' + key, sourceWindow],
              ] as const) {
                if (win.until_ms > Date.now()) throw new Busy()
                // Atomically persist initial effective window (when no row exists yet) OR a healthy
                // initialWindow upgrade (when prevInFlight === 0) inside this savepoint, and track
                // the active burst's minimum admitted width in `provider_window_bursts`.
                const prevInFlight = Number(
                  this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + k + ':')
                    ?.used ?? 0,
                )
                const effectiveWinWidth = Math.min(
                  k === acc ? cfg.capacity : Math.min(cfg.capacity, e.limit),
                  win.width,
                )
                const existingRow = this.row(
                  'SELECT width, successes, until_ms, epoch, probing FROM provider_windows WHERE k=?',
                  k,
                ) as Window | undefined
                if (!existingRow) {
                  this.exec(
                    'INSERT OR IGNORE INTO provider_windows VALUES(?,?,?,?,?,?)',
                    k,
                    effectiveWinWidth,
                    0,
                    0,
                    0,
                    0,
                  )
                } else if (
                  prevInFlight === 0 &&
                  win.probing === 0 &&
                  Date.now() >= win.until_ms &&
                  (existingRow.width < effectiveWinWidth || existingRow.successes !== win.successes)
                ) {
                  // Persist both flushed deferred-growth (preserving remaining earned `win.successes`)
                  // AND healthy initialWindow upgrades atomically inside this savepoint!
                  this.exec(
                    'INSERT OR REPLACE INTO provider_windows VALUES(?,?,?,?,?,?)',
                    k,
                    Math.max(existingRow.width, effectiveWinWidth),
                    win.successes,
                    win.until_ms,
                    win.epoch,
                    win.probing,
                  )
                }
                const burstCeiling = k === acc ? cfg.capacity : Math.min(cfg.capacity, e.limit)
                if (win.probing) {
                  this.exec('DELETE FROM provider_window_bursts WHERE k=?', k)
                  this.exec('DELETE FROM provider_window_dirty WHERE k=?', k)
                } else if (prevInFlight === 0) {
                  this.exec('DELETE FROM provider_window_dirty WHERE k=?', k)
                  this.exec(
                    'INSERT OR REPLACE INTO provider_window_bursts VALUES(?,?,?,?,?,?)',
                    k,
                    win.epoch,
                    effectiveWinWidth,
                    burstCeiling,
                    0,
                    0,
                  )
                } else {
                  const burstRow = this.row(
                    'SELECT epoch, min_width, ceiling, hold_upgrade, absent_legacy FROM provider_window_bursts WHERE k=?',
                    k,
                  ) as
                    | {
                        epoch: number
                        min_width: number
                        ceiling: number | null
                        hold_upgrade: number | null
                        absent_legacy: number | null
                      }
                    | undefined
                  const isDirtyWin = Boolean(
                    this.row('SELECT 1 FROM provider_window_dirty WHERE k=?', k),
                  )
                  const nextBurstMin = Math.min(
                    effectiveWinWidth,
                    burstRow && burstRow.epoch === win.epoch && burstRow.min_width > 0
                      ? burstRow.min_width
                      : Infinity,
                    !isDirtyWin && burstRow && burstRow.epoch === win.epoch
                      ? Infinity
                      : this.minOpenAdmittedWidth(k, k === acc, win.epoch),
                  )
                  // Clear transactional dirty marker INSIDE `SAVEPOINT admit` so any `Busy`
                  // savepoint rollback automatically restores it!
                  if (isDirtyWin) this.exec('DELETE FROM provider_window_dirty WHERE k=?', k)
                  this.exec(
                    'INSERT OR REPLACE INTO provider_window_bursts VALUES(?,?,?,?,?,?)',
                    k,
                    win.epoch,
                    nextBurstMin,
                    burstCeiling,
                    burstRow?.hold_upgrade ?? 0,
                    burstRow?.absent_legacy ?? 0,
                  )
                }
                this.reserveSlot('window:' + k + ':', win.probing ? 1 : win.width, attempt)
              }
            }
            const resumed = t.spec.resume
              ? { ref: t.resumeFrom!, session: t.resumeSession!, usage: t.resumeUsage }
              : undefined
            if (resumed?.session)
              this.reserveSlot('session:' + key + ':' + resumed.session + ':', 1, attempt)
            for (const group of new Set([
              accountKey(repo, e),
              'e:' + key,
              ...e.groups.map((g) => 'g:' + g),
            ])) {
              if (this.row('SELECT k FROM health WHERE k=?', group))
                this.reserveSlot('probe:' + group + ':', 1, attempt)
            }
            const w =
              item.work.kind === 'reader' ? normalizeReaderLease(item.work, repo.path) : item.work
            const prevWork =
              t.work && t.work.kind === 'reader' ? normalizeReaderLease(t.work, repo.path) : t.work
            check(
              !prevWork || stable(w) === stable(prevWork),
              'Task workspace cannot change across attempts',
            )
            this.lockWorkspace(t, w)
            const budgets: [string, number][] = [
              ['day:' + today(), cfg.daily],
              ['run:' + t.run, cfg.perRun],
              ['task:' + t.id, cfg.perTask],
            ]
            if (e.pricing) {
              const p = cfg.money
              if (
                !p ||
                (t.firstReserve !== undefined &&
                  e.pricing.reserve > t.firstReserve * p.maxUpgradeRatio)
              ) {
                budgetFailures++
                throw new Busy()
              }
              budgets.push(
                ['usd:day:' + today(), p.daily],
                ['usd:run:' + t.run, p.perRun],
                ['usd:task:' + t.id, p.perTask],
              )
              if (e.pricing.daily !== undefined)
                budgets.push(['usd:source:' + key + ':' + today(), e.pricing.daily])
            }
            for (const [bucket, cap] of budgets) {
              const reservation = bucket.startsWith('usd:') ? e.pricing!.reserve : e.cost
              this.exec('INSERT OR IGNORE INTO funds(k) VALUES(?)', bucket)
              if (
                !this.exec(
                  'UPDATE funds SET held=held+? WHERE k=? AND spent+held+?<=?',
                  reservation,
                  bucket,
                  reservation,
                  cap,
                ).changes
              ) {
                // Only count as a permanent budget failure when irreversible `spent` alone
                // (excluding refundable `held` reserves AND unsettled receipt-adjustable charges!)
                // exceeds `cap`.
                const fRow = this.row('SELECT spent, provisional FROM funds WHERE k=?', bucket) as
                  | { spent: number; provisional: number }
                  | undefined
                const spent = fRow?.spent ?? 0
                const provisional = bucket.startsWith('usd:') ? (fRow?.provisional ?? 0) : 0
                if (Math.max(0, spent - provisional) + reservation > cap) budgetFailures++
                throw new Busy()
              }
              this.exec('INSERT INTO reserved VALUES(?,?,?)', attempt, bucket, reservation)
            }
            const prior = resumed
            const snippets = fill(
              deps.map((d) => d.summary ?? ''),
              320,
            )
            const context = deps.map((d, i) => ({
              task: d.node.id,
              state: d.phase,
              reason: d.reason,
              changes: d.changes,
              summary: snippets[i],
              ref: d.ref,
            }))
            const depSnapshots = deps.length
              ? Object.fromEntries(
                  deps.map((d) => [
                    d.node.id,
                    { ref: d.ref ?? null, epoch: d.epoch, phase: d.phase },
                  ]),
                )
              : undefined
            const continuation = t.ref
              ? {
                  previous: t.ref,
                  checkpoint: t.expected,
                  changes: t.changes,
                  reason: t.reason,
                  summary: t.summary,
                  instruction:
                    'Inspect current work first. Preserve existing changes. Never replay external actions.',
                }
              : undefined
            const goal = [
              t.node.goal.includes(t.spec.goal) ? '' : t.spec.goal,
              t.node.goal,
              t.node.verify,
              t.input,
              context.length ? JSON.stringify({ evidence: context }) : '',
              continuation ? JSON.stringify(continuation) : '',
              t.node.id === 'planner' && t.spec.workflow === 'plan'
                ? 'Roles: ' + Object.keys(cfg.roles).join(', ')
                : '',
            ]
              .filter(Boolean)
              .join('\n')
            const now = Date.now()
            // R49 P1-02, R50 P1-02 & R51 P1-03: Preserve `unlaunchedBaseline: true` across retries
            // of an unlaunched writer (including proven-unstarted `resume_incompatible` blocks!).
            const unlaunchedBaseline =
              Boolean(w.writer && w.kind !== 'preparing' && !t.expected) &&
              !this.row(
                `SELECT 1 FROM attempts
                 WHERE task=?
                   AND (closed=0 OR outcome NOT IN ('prepare','prepare_failed','environment_changed','local_backpressure','host_unstarted','resume_binding_mismatch','resume_incompatible'))
                 LIMIT 1`,
                t.id,
              )
            check(
              engineSupportsAccess(e.engine, w.writer ? 'rw' : 'ro'),
              'Engine ' + e.engine + ' does not support access ' + (w.writer ? 'rw' : 'ro'),
            )
            check(
              engineAllowsNetwork(e.engine, repo),
              'Engine ' + e.engine + ' requires network authorization',
            )
            const job: Job = {
              run: t.run,
              task: t.id,
              epoch: t.epoch + 1,
              attempt,
              source: key,
              endpoint: e,
              repo,
              facts,
              repoKey: t.spec.repo,
              routingRevision: routingFingerprint(repo, e),
              providerEpoch: accountWindow.epoch,
              sourceEpoch: sourceWindow.epoch,
              providerWidth: Math.min(cfg.capacity, accountWindow.probing ? 1 : accountWindow.width),
              sourceWidth: Math.min(
                cfg.capacity,
                e.limit,
                sourceWindow.probing ? 1 : sourceWindow.width,
              ),
              memoryMiB: estimate(cfg.admission, e, w.writer),
              generation: generation(repo, e),
              authEpoch:
                this.row('SELECT epoch FROM auth_versions WHERE account=?', accountKey(repo, e))
                  ?.epoch ?? 0,
              workspace: w,
              goal,
              role: t.node.role,
              ...(t.node.context ? { context: t.node.context } : {}),
              ...(t.node.requireContext ? { requireContext: true } : {}),
              timeout: cfg.timeoutMs,
              expected: t.expected,
              ...(unlaunchedBaseline ? { unlaunchedBaseline: true } : {}),
              ...(boundExpectedWriter ? { expectedWriter: boundExpectedWriter } : {}),
              session: prior?.session,
              resumeFrom: prior?.ref,
              priorRef: t.ref ?? null,
              ...(depSnapshots ? { depSnapshots } : {}),
              previousUsage: prior?.usage,
              submittedAt: t.createdAt ?? now,
              admittedAt: now,
            }
            let increment: number | undefined
            let attachedHostId: string | undefined
            let attachedDomKey: string | undefined
            let attachedHostRef: DomainHostRow | undefined
            let attachedBucket: DomainHostBucket | undefined
            let spawnedHostEntry: { domKey: string; host: DomainHostRow } | undefined
            if (gate) {
              const { width, key: domain, extra } = layout(job, cfg.admission)
              const domKey = domain + ':' + Number(repo.warmMs > 0)
              let existing: DomainHostRow | undefined
              if (eligible(job)) {
                let domEntry = txDomainHosts.get(domKey)
                if (!domEntry) {
                  const rows = this.rows(
                    `SELECT id, state, used_lanes AS used, width, created
                     FROM hosts
                     WHERE domain=? AND state IN ('starting','running') AND used_lanes < width
                       AND (? OR used_lanes > 0)
                       AND (state = 'running' OR EXISTS(
                         SELECT 1 FROM host_attempts ha
                         LEFT JOIN actions ac ON ac.attempt = ha.attempt
                         WHERE ha.attempt = hosts.id AND (ha.closed = 0 OR ac.state = 'completed')
                       ))
                     ORDER BY
                       CASE WHEN state='running' AND used_lanes > 0 THEN 0
                            WHEN state='running' THEN 1
                            ELSE 2 END,
                       used_lanes DESC, created ASC, id ASC`,
                    domain,
                    Number(repo.warmMs > 0),
                  ) as DomainHostRow[]
                  domEntry = buildDomainHostEntry(rows, gate)
                  txDomainHosts.set(domKey, domEntry)
                }
                const adaptive =
                  cfg.admission.workerBudgetMiB === 'auto' || Boolean(cfg.admission.adaptiveMemory)
                const picked = pickAttachableHost(
                  domEntry,
                  gate,
                  txGateEpoch,
                  e,
                  key,
                  extra,
                  adaptive,
                  w.writer,
                )
                existing = picked?.host
                if (picked) {
                  increment = picked.delta
                  attachedHostId = picked.host.id
                  attachedDomKey = domKey
                  attachedHostRef = picked.host
                  attachedBucket = picked.bucket
                }
              }
              if (!existing && !gate.canRun(e, w.writer, undefined, false)) {
                throw new Busy()
              }
              job.hostId = existing?.id ?? attempt
              job.width = width
              job.admittedIncrement = existing ? increment : undefined
              job.hostLimitMiB = job.memoryMiB! + extra * (width - 1)
              if (!existing) {
                this.exec(
                  "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created) VALUES(?,?,'starting',?,?,?,?,?)",
                  attempt,
                  domain,
                  width,
                  job.memoryMiB!,
                  extra,
                  Number(w.writer),
                  now,
                )
                if (width > 1) {
                  spawnedHostEntry = {
                    domKey,
                    host: { id: attempt, state: 'starting', used: 1, width, created: now },
                  }
                }
              }
            }
            // P0-01: Physical attempt sequence `nextN` is strictly monotonic (initialized from DB
            // MAX(n) for seamless migration/restarts) and decoupled from logical retry budget `tries`.
            const maxDbN =
              this.row('SELECT coalesce(max(n), 0) AS n FROM attempts WHERE task=?', t.id)?.n ?? 0
            const nextN = Math.max(t.attemptSeq ?? t.tries ?? 0, maxDbN) + 1
            this.exec(
              'INSERT INTO attempts(id,task,n,endpoint,epoch) VALUES(?,?,?,?,?)',
              attempt,
              t.id,
              nextN,
              key,
              job.epoch,
            )
            if (job.hostId)
              this.exec('INSERT INTO host_attempts(attempt,host) VALUES(?,?)', attempt, job.hostId)
            this.statement('INSERT INTO dispatch_outbox VALUES(?,?,?,?)').run(
              attempt,
              JSON.stringify(job),
              w.kind === 'preparing' ? 'preparing' : 'pending',
              now,
            )
            if (boundExpectedWriter) {
              this.statement(
                'INSERT OR IGNORE INTO reader_view_refs(view_id, ref_key) VALUES(?,?)',
              ).run(readerViewId(boundExpectedWriter), 'outbox:' + attempt)
            }
            this.exec("INSERT INTO actions VALUES(?,'intent','',?)", attempt, now)
            // R38 P2-04: Perform route-specific mutations on a fresh task copy so a savepoint
            // rollback (Busy / transient FS / transient DB) NEVER leaks inflated counters or a
            // rolled-back attempt `ref` into the next candidate route!
            const candTask: Task = { ...t, ...details({}) }
            candTask.firstReserve ??= e.pricing?.reserve ?? 0
            if (candTask.prev && key !== candTask.prev) {
              candTask.switches = (candTask.switches ?? 0) + 1
              this.event(candTask, 'source_changed', candTask.prev + ' -> ' + key)
            }
            if (candTask.floor && e.tier > candTask.floor) candTask.upgrades++
            if (w.kind !== 'preparing') candTask.work = w
            candTask.prev = key
            candTask.epoch++
            candTask.tries++
            candTask.attemptSeq = nextN
            candTask.floor = e.tier
            candTask.ref = attempt
            candTask.archiveState = undefined
            candTask.resumable = undefined
            this.persistClassScoped(candTask, w.kind === 'preparing' ? 'preparing' : 'running')
            txDepCache.delete(candTask.run + '\0' + candTask.node.id)
            this.db.exec('RELEASE admit')
            Object.assign(t, candTask)
            if (gate) {
              gate.reserve(e, w.writer, increment, attachedHostId)
              txGateEpoch++
            }
            if (attachedHostRef && attachedDomKey && attachedBucket) {
              attachedHostRef.used++
              const domEntry = txDomainHosts.get(attachedDomKey)
              if (domEntry) {
                if (attachedBucket === domEntry.runningIdle) {
                  domEntry.runningIdle.cursor++
                  if (attachedHostRef.used < attachedHostRef.width) {
                    domEntry.runningBusy.hosts.push(attachedHostRef)
                  }
                } else if (attachedHostRef.used >= attachedHostRef.width) {
                  attachedBucket.cursor++
                }
              }
            } else if (spawnedHostEntry) {
              const domEntry = txDomainHosts.get(spawnedHostEntry.domKey)
              if (domEntry) domEntry.startingBusy.hosts.push(spawnedHostEntry.host)
            }
            result.push(job)
            admittedThisTask = true
            break
          } catch (error) {
            this.db.exec('ROLLBACK TO admit;RELEASE admit')
            this._pendingRoVersion = preSavepointRoVer
            this._pendingRwVersion = preSavepointRwVer
            if (error instanceof Busy) continue
            if (isTransientFsError(error) || isTransientDbError(error)) {
              taskTransientError = true
              continue
            }
            throw error
          }
        }
        // R36 P2-15: Merge savepoint & candidate transient errors per task ONLY when the task
        // remained unadmitted (successful fallback route B clears the task's transient flag!).
        if (!admittedThisTask && (route.hadTransientError || taskTransientError)) {
          if (item.work.writer) hadRwTransientError = true
          else hadRoTransientError = true
        }
        if (
          route.allKeys.length > 0 &&
          ((route.keys.length === route.original && budgetFailures === route.keys.length) ||
            !this.hasAnyRouteWithinBudget(t, router, route.allKeys, false))
        ) {
          this.persist(t, 'blocked', 'Budget exhausted', true)
          txDepCache.delete(t.run + '\0' + t.node.id)
          queueSeedPropagation(t)
        }
      }
      for (const [runId, entry] of seedsToPropagateByRun) {
        this.propagateBlockedFromSeedsInTx(runId, [...entry.seeds], entry.spec)
      }
      this._lastAdmitTransientClasses = { ro: hadRoTransientError, rw: hadRwTransientError }
      this._lastAdmitHadTransientError = hadRoTransientError || hadRwTransientError
      let roFast: string | undefined
      let rwFast: string | undefined
      let roFrom: string | undefined
      let rwFrom: string | undefined
      let roRemoved: string[] | undefined
      let rwRemoved: string[] | undefined
      if (result.length) {
        const dbVersAtTxEnd = this.readDbPendingVersions()
        const admittedRoIds = new Set<string>()
        const admittedRwIds = new Set<string>()
        for (const j of result) {
          if (j.workspace.writer) admittedRwIds.add(j.task)
          else admittedRoIds.add(j.task)
        }
        if (admittedRoIds.size && this._pendingClassCache.ro) {
          const preDelta = this._pendingDelta.ro
          this._pendingDelta.ro = undefined
          if (
            this._pendingClassCache.ro.dbVersion === dbVersAtTxStart.ro &&
            this._pendingClassCache.ro.version === startRoVer &&
            this._pendingClassCache.ro.version + admittedRoIds.size === this._pendingRoVersion
          ) {
            for (const tid of admittedRoIds) this._pendingClassCache.ro.itemsById.delete(tid)
            this._pendingClassCache.ro.version = this._pendingRoVersion
            this._pendingClassCache.ro.dbVersion = dbVersAtTxEnd.ro
            this._syncedDbRoVer = dbVersAtTxEnd.ro
            if (
              preDelta &&
              preDelta.toVer === startRoVer &&
              preDelta.dbVer === dbVersAtTxStart.ro &&
              preDelta.added.length === 0
            ) {
              roFrom = String(preDelta.fromVer)
              roRemoved = preDelta.removed
            } else {
              roFrom = String(startRoVer)
              roRemoved = []
            }
            roFast = String(this._pendingRoVersion)
          } else if (this._pendingClassCache.ro.dbVersion !== dbVersAtTxStart.ro) {
            this._pendingClassCache.ro = undefined
          }
        }
        if (admittedRwIds.size && this._pendingClassCache.rw) {
          const preDelta = this._pendingDelta.rw
          this._pendingDelta.rw = undefined
          if (
            this._pendingClassCache.rw.dbVersion === dbVersAtTxStart.rw &&
            this._pendingClassCache.rw.version === startRwVer &&
            this._pendingClassCache.rw.version + admittedRwIds.size === this._pendingRwVersion
          ) {
            for (const tid of admittedRwIds) this._pendingClassCache.rw.itemsById.delete(tid)
            this._pendingClassCache.rw.version = this._pendingRwVersion
            this._pendingClassCache.rw.dbVersion = dbVersAtTxEnd.rw
            this._syncedDbRwVer = dbVersAtTxEnd.rw
            if (
              preDelta &&
              preDelta.toVer === startRwVer &&
              preDelta.dbVer === dbVersAtTxStart.rw &&
              preDelta.added.length === 0
            ) {
              rwFrom = String(preDelta.fromVer)
              rwRemoved = preDelta.removed
            } else {
              rwFrom = String(startRwVer)
              rwRemoved = []
            }
            rwFast = String(this._pendingRwVersion)
          } else if (this._pendingClassCache.rw.dbVersion !== dbVersAtTxStart.rw) {
            this._pendingClassCache.rw = undefined
          }
        }
      }
      this._lastAdmitFastPatched = { ro: roFast, rw: rwFast, roFrom, rwFrom, roRemoved, rwRemoved }
      return result
    })
  }
  job(ref: string): Job {
    const r = this.row('SELECT job FROM dispatch_outbox WHERE attempt_id=?', ref)
    check(r, 'Unknown artifact')
    const j = JSON.parse(r.job) as Job
    normalizeLegacyReaderWorkspace(j.workspace, j.repo?.path)
    return j
  }
  metrics() {
    const totals = this.row(
      "SELECT count(*) AS attempts,sum(closed) AS closed,sum(CASE WHEN closed=1 AND outcome!='completed' THEN 1 ELSE 0 END) AS attemptsFailed FROM attempts",
    )
    const states = this.rows('SELECT phase,count(*) AS count FROM tasks GROUP BY phase')
    const changes = this.row("SELECT count(*) AS switches FROM events WHERE kind='source_changed'")
    const warm = this.row("SELECT count(*) AS warm FROM events WHERE kind='warm_turn'")
    const units = this.rows('SELECT state,count(*) AS count FROM actions GROUP BY state')
    return { ...totals, ...changes, ...warm, states, units }
  }
  hosts() {
    return this.rows(
      `SELECT h.*, coalesce(hl.used, 0) AS used
       FROM hosts h
       LEFT JOIN host_open_lanes hl ON hl.host = h.id
       WHERE h.state!='dead'`,
    )
  }
  outstanding() {
    return this.rows("SELECT * FROM dispatch_outbox WHERE state!='closed'").map((r) => {
      const job = JSON.parse(r.job) as Job
      normalizeLegacyReaderWorkspace(job.workspace, job.repo?.path)
      return { ...r, job }
    })
  }
  markSent(job: Job) {
    this.exec(
      "UPDATE actions SET state='dispatched',at=? WHERE attempt=? AND state='intent'",
      Date.now(),
      job.attempt,
    )
    this.exec(
      "UPDATE dispatch_outbox SET state='sent' WHERE attempt_id=? AND state='pending'",
      job.attempt,
    )
  }
  private clearObsoleteReviewFields(t: Task, preserveRef = false) {
    t.summary = undefined
    t.changes = undefined
    t.session = undefined
    t.resumable = undefined
    t.archiveState = undefined
    t.verifiedDigest = undefined
    delete t.needsReverify
    if (!preserveRef) t.ref = undefined
    // Preserve writer workspace & checkpoint digest (`t.work` and `t.expected`) as integrity and
    // reconciliation fences on writer tasks; clear reader workspace bindings so readers re-resolve!
    const isWriterTask = t.node.access === 'rw' || Boolean(t.work?.writer)
    if (!isWriterTask) {
      t.expected = undefined
      t.work = undefined
    }
  }
  // Transactionally validate dependency freshness for BOTH `coordinator_review` AND any dependent
  // task (`t.node.deps.length > 0`), including legacy HEAD-generated jobs lacking `depSnapshots`
  // (using trailing generated `{"evidence":...}` + attempt ordering, failing closed on missing or
  // unverifiable legacy evidence!).
  private isDependentAttemptStaleInTx(t: Task, job: Job): boolean {
    if (!t.node.deps.length) return false
    const isReview = t.spec.workflow === 'plan' && t.node.id === reviewId
    const deps = this.depTasks(t.run, t.node.deps, { spec: t.spec })
    // R27 P1-01: Any dependent reader targeting a single verified writer MUST carry a matching
    // `expectedWriter` binding (rejecting pre-upgrade legacy readers whose writer workspace may
    // have mutated in place without changing identity/ref/phase!).
    if (!job.workspace.writer && job.workspace.kind === 'reader' && !t.spec.resume) {
      const expWriter = this.expectedWriterForDependentReaderInTx(t, deps)
      if (
        expWriter &&
        (!job.expectedWriter ||
          job.expectedWriter.digest !== expWriter.digest ||
          stable(job.expectedWriter.workspace) !== stable(expWriter.workspace))
      ) {
        return true
      }
    }
    let legacyEvidenceByNode: Map<string, { state?: string; ref?: string | null }> | undefined
    if (!job.depSnapshots) {
      const lines = (job.goal || '').split('\n').filter((ln) => ln.length > 0)
      let evIdx = lines.length - 1
      if (evIdx >= 0 && lines[evIdx].startsWith('{')) {
        try {
          const lastObj = JSON.parse(lines[evIdx])
          if (
            lastObj &&
            typeof lastObj === 'object' &&
            typeof lastObj.previous === 'string' &&
            typeof lastObj.instruction === 'string'
          ) {
            evIdx--
          }
        } catch {}
      }
      if (evIdx >= 0 && lines[evIdx].startsWith('{"evidence":')) {
        try {
          const parsed = JSON.parse(lines[evIdx])
          if (
            parsed &&
            typeof parsed === 'object' &&
            Object.keys(parsed).length === 1 &&
            Array.isArray(parsed.evidence)
          ) {
            legacyEvidenceByNode = new Map()
            for (const ev of parsed.evidence) {
              if (ev && typeof ev.task === 'string') {
                legacyEvidenceByNode.set(ev.task, {
                  state: typeof ev.state === 'string' ? ev.state : undefined,
                  ref: typeof ev.ref === 'string' ? ev.ref : null,
                })
              }
            }
          }
        } catch {}
      }
    }
    const attemptRowid = !job.depSnapshots
      ? (this.row('SELECT rowid FROM attempts WHERE id=?', job.attempt)?.rowid as
          | number
          | undefined)
      : undefined
    return (
      deps.length !== t.node.deps.length ||
      deps.some((d) => {
        if (isReview ? !finished.includes(d.phase) : !good(d)) return true
        if (job.depSnapshots) {
          const snap = job.depSnapshots[d.node.id]
          if (!snap) return true
          return (
            (d.ref ?? null) !== snap.ref ||
            d.epoch !== snap.epoch ||
            d.phase !== snap.phase
          )
        }
        const leg = legacyEvidenceByNode?.get(d.node.id)
        if (!leg || leg.state !== d.phase || leg.ref !== (d.ref ?? null)) return true
        if (
          attemptRowid !== undefined &&
          this.row(
            'SELECT 1 FROM attempts WHERE task=? AND rowid>? LIMIT 1',
            d.id,
            attemptRowid,
          )
        ) {
          return true
        }
        return false
      })
    )
  }
  uncertain(job: Job, reason: string, stopReason?: Outcome['stopReason']) {
    this.tx(() => {
      const t = this.task(job.task)
      const hasOpenAttempt = Boolean(
        this.row('SELECT 1 FROM attempts WHERE id=? AND closed=0', job.attempt),
      )
      if (
        (t.ref === job.attempt && (active(t) || hasOpenAttempt)) ||
        (hasOpenAttempt && ['blocked', 'cancelled'].includes(t.phase))
      ) {
        t.ref = job.attempt
        t.stopReason = stopReason
        t.possiblyExternal = stopReason === 'host_lost'
        t.externalEvidence = t.possiblyExternal ? reason : undefined
        t.recoveryHint = 'Check the attempt and workspace before reconciling.'
        if (this.isDependentAttemptStaleInTx(t, job)) this.clearObsoleteReviewFields(t, true)
        this.exec(
          "UPDATE actions SET state='uncertain',detail=?,at=? WHERE attempt=?",
          reason,
          Date.now(),
          job.attempt,
        )
        this.persist(t, 'reconcile', reason)
      }
    })
  }
  private cool(job: Job, result: Outcome) {
    const fault = result.fault!
    if (fault === 'auth') {
      const key = accountKey(job.repo, job.endpoint)
      const authRow = this.row(
        'SELECT generation, epoch FROM auth_versions WHERE account=?',
        key,
      ) as { generation?: string; epoch?: number } | undefined
      const epoch = authRow?.epoch ?? 0
      const reported =
        result.generation === 'offline' ? job.generation : (result.generation ?? job.generation)
      // R35 P2-08: Enforce the DB authEpoch fence BEFORE reading the filesystem generation marker
      // so an obsolete attempt from a prior authorization epoch can NEVER install a cooldown
      // against a newly reauthorized account even if the marker read fails transiently!
      if (epoch !== (job.authEpoch ?? 0)) return
      let gen: string | undefined
      try {
        gen = generation(job.repo, job.endpoint)
      } catch (e) {
        // R34 P1-03: Isolate transient OperationalFsError on auth generation marker from terminal
        // settlement so durable results are NEVER rolled back into `reconcile`!
        if (!isTransientFsError(e)) throw e
      }
      if (gen !== undefined) {
        if (reported !== undefined && reported !== gen) return
        this.exec('INSERT OR REPLACE INTO auth_versions VALUES(?,?,?)', key, gen, epoch)
        this.exec('INSERT OR REPLACE INTO auth_exclusions VALUES(?,?,?)', job.task, key, gen)
      } else if (
        authRow?.generation !== undefined &&
        reported !== undefined &&
        reported !== authRow.generation
      ) {
        return
      }
    }
    const until =
      Date.now() +
      Math.max(
        1000,
        result.delay ??
          (
            { quota: 900000, limit: 30000, auth: 60000, billing: 86400000 } as Record<
              string,
              number
            >
          )[fault] ??
          30000,
      )
    const affected =
      fault === 'auth'
        ? [accountKey(job.repo, job.endpoint)]
        : ['limit', 'quota', 'billing'].includes(fault)
          ? job.endpoint.groups.map((g) => 'g:' + g)
          : ['e:' + job.source]
    for (const key of affected)
      this.exec(
        "INSERT INTO health VALUES(?,?,?) ON CONFLICT(k) DO UPDATE SET until_ms=max(until_ms,excluded.until_ms),fault=excluded.fault WHERE health.fault<>'cost_review'",
        key,
        until,
        fault,
      )
  }
  // R25 P2-03 & R26 P2-03: Track mutated attempts individually in `outbox_dirty_attempts`
  // until closure so a sibling completion clearing `provider_window_dirty` can NEVER mask
  // this attempt's mutated widths/epochs (zero extra JSON parsing on clean completions!).
  private consumeClosingWindowJobInTx(job: Job): Job {
    const dirtyAttempt = Boolean(
      this.row('SELECT 1 FROM outbox_dirty_attempts WHERE attempt_id=?', job.attempt),
    )
    if (!dirtyAttempt) return job
    let winJob = job
    if (job.repo.network) {
      const closingOutboxRow = this.row(
        'SELECT job FROM dispatch_outbox WHERE attempt_id=?',
        job.attempt,
      ) as { job: string } | undefined
      if (closingOutboxRow?.job) {
        try {
          const stored = JSON.parse(closingOutboxRow.job)
          if (stored && typeof stored === 'object') {
            winJob = {
              ...job,
              providerWidth: stored.providerWidth,
              sourceWidth: stored.sourceWidth,
              providerEpoch: stored.providerEpoch,
              sourceEpoch: stored.sourceEpoch,
            }
          }
        } catch {}
      }
    }
    this.exec('DELETE FROM outbox_dirty_attempts WHERE attempt_id=?', job.attempt)
    return winJob
  }
  finish(
    job: Job,
    result: Outcome,
    cfg: Config,
    preCasPrep?:
      | { ok: true; proofs: Map<string, CasFileMeta> }
      | { ok: false; reason: string; proofs: Map<string, CasFileMeta> },
    throwOnCasStatMutated = false,
  ) {
    result = settlementOutcome(job, result)
    const summary = clip(result.answer, 120)
    const isLocalBackpressure = Boolean(result.localBackpressure && !result.uncertain)
    // P0-02 & P1-02: Bind Writer verification digest strictly to final checkpoint digest (both Git & Copy)
    // and unify Scheduler `verificationMismatch` with direct `Store.finish()` handling!
    const needsStrictWriterVerify =
      job.workspace.writer &&
      !result.prepareFailed &&
      result.fault !== 'environment_changed' &&
      !isLocalBackpressure &&
      !result.fault &&
      Boolean(result.verified) &&
      (result.deniedOps ?? 0) === 0 &&
      !result.uncertain &&
      Boolean(result.checkpoint)
    const writerVerifyMismatch =
      (job.workspace.writer &&
        !result.prepareFailed &&
        result.fault !== 'environment_changed' &&
        !isLocalBackpressure &&
        !result.fault &&
        !result.uncertain &&
        Boolean(result.verificationMismatch)) ||
      (needsStrictWriterVerify &&
        (typeof result.verifiedDigest !== 'string' ||
          !/^[0-9a-f]{64}$/.test(result.verifiedDigest) ||
          result.verifiedDigest !== result.checkpoint))
    // P1-02, P2-01, A4, R41 P2-12 & R42 P2-10: Perform ALL CAS file reading, SHA-256 verification,
    // and workspace-backed self-healing OUTSIDE `BEGIN IMMEDIATE` (and off-thread across ALL retries
    // when `throwOnCasStatMutated` is set by the scheduler!).
    const needsStrictGitCas =
      job.workspace.kind === 'git' && needsStrictWriterVerify && !writerVerifyMismatch
    // R44 P2-14: Exclude `prepareFailed`, `environment_changed`, and confirmed `localBackpressure`
    // (pre-dispatch refunds that never use `casPrep`) so `Store.finish()` never runs synchronous
    // CAS preparation for them!
    const isGitWriterWithCkpt =
      job.workspace.kind === 'git' &&
      job.workspace.writer &&
      Boolean(result.checkpoint) &&
      !result.prepareFailed &&
      result.fault !== 'environment_changed' &&
      !isLocalBackpressure

    const maxCasAttempts = throwOnCasStatMutated ? 1 : 3
    for (let casAttempt = 0; casAttempt < maxCasAttempts; casAttempt++) {
      const casPrep =
        casAttempt === 0 && preCasPrep !== undefined
          ? preCasPrep
          : isGitWriterWithCkpt
            ? this.prepareGitWriterCasProofOffLock(job, result, needsStrictGitCas)
            : ({ ok: true as const, proofs: new Map<string, CasFileMeta>() })
      try {
        return this.tx(() => {
          const t = this.task(job.task)
          if (t.ref !== job.attempt || t.epoch !== job.epoch || !active(t)) return false
          Object.assign(t, details(result))
          // Inside `BEGIN IMMEDIATE`, ONLY microsecond `lstatSync` metadata verification — ZERO file byte reads!
          const willVerifyWriter =
            (needsStrictWriterVerify || Boolean(result.verificationMismatch)) &&
            t.phase !== 'cancelling'
          const willVerifyStrictCas = needsStrictGitCas && t.phase !== 'cancelling'
          if (willVerifyStrictCas && casPrep.ok && casPrep.proofs.size > 0) {
            for (const [d, proofMeta] of casPrep.proofs) {
              const objPath = join(state, 'objects', d)
              const st = lstatSync(objPath, { bigint: true, throwIfNoEntry: false })
              if (!st || !st.isFile() || st.isSymbolicLink()) {
                throw new CasStatMutatedError('CAS object disappeared concurrently: ' + d)
              }
              const curMeta = casMetaFromStat(st)
              const rec = this.row(
                'SELECT verified_identity, verified_size, verified_mtime_ns, verified_ctime_ns FROM cas_objects WHERE digest=?',
                d,
              )
              const matchesDb =
                Boolean(rec) &&
                rec.verified_identity === curMeta.curId &&
                Number(rec.verified_size) === curMeta.curSize &&
                rec.verified_mtime_ns === curMeta.curMtime &&
                rec.verified_ctime_ns === curMeta.curCtime
              if (!matchesDb && !casMetaMatches(curMeta, proofMeta)) {
                throw new CasStatMutatedError('CAS object stat changed concurrently: ' + d)
              }
            }
          }
          if (
            !this.exec(
              'UPDATE attempts SET closed=1,outcome=? WHERE id=? AND closed=0',
              result.prepareFailed
                ? result.fault || 'completed'
                : result.fault === 'environment_changed'
                  ? 'environment_changed'
                  : isLocalBackpressure
                    ? 'local_backpressure'
                    : willVerifyWriter && writerVerifyMismatch
                      ? 'verification_mismatch'
                      : willVerifyStrictCas && !casPrep.ok
                        ? 'cas_integrity_failed'
                        : result.fault || 'completed',
              job.attempt,
            ).changes
          )
            return false
          const winJob = this.consumeClosingWindowJobInTx(job)
          this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", job.attempt)
          if (result.prepareFailed) {
            for (const b of this.rows('SELECT * FROM reserved WHERE attempt=?', job.attempt))
              this.exec('UPDATE funds SET held=held-? WHERE k=?', b.amount, b.k)
            this.exec(
              "UPDATE actions SET state='prepare_failed',detail=?,at=? WHERE attempt=?",
              result.reason ?? '',
              Date.now(),
              job.attempt,
            )
            const hadWinLease = Boolean(
              this.row(
                "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
                job.attempt,
              ),
            )
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
            if (hadWinLease) this.releaseWindowBurstOnAttemptClose(job.attempt, winJob, cfg)
            // R49 P1-04, R51 P1-05/P1-06 & R52 P1-04: Pre-launch unlaunched-baseline drift or Copy
            // baseline/boundary corruption detected inside `host-supervisor`, `sandbox`, or
            // `verifyWorkspace` refunds all reservations with zero billing while PRESERVING task
            // workspace ownership (`t.work`) in `reconcile`!
            if (job.workspace.writer && this.isWriterBaselineDriftReason(result.reason)) {
              this.persist(t, 'reconcile', result.reason)
              return true
            }
            this.release(t)
            if (this.isDependentAttemptStaleInTx(t, job)) {
              this.clearObsoleteReviewFields(t)
            }
            if (t.spec.resume && t.resumeFrom && t.resumeSession && t.resumeSource) {
              const jobCheck = this.inspectOutstandingResumeJob(t, job, { checkArchive: false })
              if (!jobCheck.ok) this.restoreRoutingStateFromHistoryInTx(t, [])
            }
            // ACP/Gemini may reject auth before prompt submission. Keep the refund
            // above, but cool the account and allow normal routing to another source.
            if (
              (job.endpoint.engine === 'agy' || job.endpoint.engine === 'gemini') &&
              !job.workspace.writer &&
              job.repo.network &&
              result.fault === 'auth' &&
              result.stopReason !== 'deadline_exceeded' && result.stopReason !== 'user_cancelled' &&
              t.phase !== 'cancelling'
            ) {
              this.cool(job, result)
              if (!t.spec.resume && t.tries < cfg.maxAttempts) {
                this.persist(
                  t,
                  'queued',
                  job.endpoint.engine === 'gemini'
                    ? 'Gemini authentication required before launch'
                    : 'Agy authentication required before prompt',
                )
                return true
              }
            }
            this.persist(
              t,
              (t.phase === 'cancelling' || result.stopReason === 'user_cancelled') &&
                result.stopReason !== 'deadline_exceeded' ? 'cancelled' : 'failed',
              result.reason ?? 'PREPARE_FAILED',
            )
            return true
          }
          // P1-07: Pre-dispatch environment change refunds all reservations without billing or
          // health/cost_review penalties, and cleanly re-queues for fresh Facts resolution.
          if (result.fault === 'environment_changed') {
            for (const b of this.rows('SELECT * FROM reserved WHERE attempt=?', job.attempt))
              this.exec('UPDATE funds SET held=held-? WHERE k=?', b.amount, b.k)
            this.exec(
              "UPDATE actions SET state='environment_changed',detail=?,at=? WHERE attempt=?",
              result.reason ?? '',
              Date.now(),
              job.attempt,
            )
            const hadWinLease = Boolean(
              this.row(
                "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
                job.attempt,
              ),
            )
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
            if (hadWinLease) this.releaseWindowBurstOnAttemptClose(job.attempt, winJob, cfg)
            if (this.isDependentAttemptStaleInTx(t, job)) {
              this.clearObsoleteReviewFields(t)
            }
            if (t.phase === 'cancelling') {
              this.release(t)
              this.persist(t, 'cancelled')
              return true
            }
            let routingRestored = false
            if (t.spec.resume) {
              const jobCheck = this.inspectOutstandingResumeJob(t, job, { checkArchive: false })
              if (!jobCheck.ok) {
                if (jobCheck.action === 'block') {
                  this.release(t)
                  this.persist(t, 'blocked', jobCheck.reason)
                  return true
                }
                if (t.resumeFrom && t.resumeSession && t.resumeSource) {
                  this.restoreRoutingStateFromHistoryInTx(t, [])
                  routingRestored = true
                }
              }
            }
            t.envRetries = (t.envRetries ?? 0) + 1
            if (!routingRestored) t.tries = Math.max(0, t.tries - 1)
            if (t.envRetries <= 3) {
              this.persist(t, 'queued', 'Environment changed before dispatch; re-admitting')
            } else if (
              job.workspace.writer &&
              typeof result.reason === 'string' &&
              result.reason.includes('TRANSIENT_PREPARE_FS_ERROR')
            ) {
              // R54 P1-02: Preserve writer workspace ownership in `reconcile` if repeated
              // pre-dispatch transient FS errors exhaust retries instead of releasing leases!
              this.persist(t, 'reconcile', result.reason)
            } else {
              this.release(t)
              this.persist(t, 'blocked', 'Environment changed repeatedly before dispatch')
            }
            return true
          }
          // R1-06 & Neon #7: Confirmed pre-dispatch local backpressure (`capacity-full` / `session-busy`)
          // refunds all reservations with zero billing/provisional/cost_review, skips provider
          // windows/cooldown/scoring penalties, preserves `t.tries`, and applies bounded backoff.
          if (isLocalBackpressure) {
            for (const b of this.rows('SELECT * FROM reserved WHERE attempt=?', job.attempt))
              this.exec('UPDATE funds SET held=held-? WHERE k=?', b.amount, b.k)
            this.exec(
              "UPDATE actions SET state='local_backpressure',detail=?,at=? WHERE attempt=?",
              result.reason ?? '',
              Date.now(),
              job.attempt,
            )
            const hadWinLease = Boolean(
              this.row(
                "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
                job.attempt,
              ),
            )
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
            if (hadWinLease) this.releaseWindowBurstOnAttemptClose(job.attempt, winJob, cfg)
            // R4-04: Persist current attempt session (e.g., Gemini `g_...` on `session-busy`)
            // before cancelling, requeue, or exhaustion returns so it is never lost or left on a
            // stale prior engine session after failover.
            if (result.session) t.session = result.session
            if (this.isDependentAttemptStaleInTx(t, job)) {
              this.clearObsoleteReviewFields(t)
            }
            t.tries = Math.max(0, t.tries - 1)
            if (t.phase === 'cancelling') {
              this.release(t)
              this.persist(t, 'cancelled')
              return true
            }
            t.preClaimRetries = (t.preClaimRetries ?? 0) + 1
            t.preClaimNotBefore =
              Date.now() +
              Math.max(250, Math.min(30_000, Number.isFinite(result.delay) ? result.delay! : 1500))
            if (t.preClaimRetries <= 8) {
              this.persist(t, 'queued', result.reason ?? 'Local capacity backpressure; backing off')
            } else {
              this.release(t)
              this.persist(
                t,
                'failed',
                'Local backpressure retries exhausted: ' + (result.reason ?? 'capacity-full'),
              )
            }
            return true
          }
          // Reached real engine execution: reset consecutive pre-dispatch environment & pre-claim counters.
          t.envRetries = 0
          t.preClaimRetries = 0
          t.preClaimNotBefore = undefined
          const isWriterCheckpointMismatch =
            !job.workspace.writer &&
            !result.verified &&
            typeof result.reason === 'string' &&
            result.reason.startsWith('WRITER_CHECKPOINT_MISMATCH:')
          this.settle(job, result)
          this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
          t.summary = isWriterCheckpointMismatch ? undefined : summary
          t.changes = result.changes
          t.session = result.session
          if (result.session && !job.workspace.writer && !result.fault) {
            // R54 P2-08 & R55 P2-13: Require a genuine regular file (`probeRegularFileExistsStrict`)
            // while propagating transient FS lookup errors so terminal settlement rolls back for
            // retry instead of overwriting a valid archive to `failed` when `hostDead` is true!
            const archiveExists = probeRegularFileExistsStrict(
              join(dir(job.attempt), 'native-session'),
            )
            const hostRow = job.hostId
              ? this.row('SELECT state FROM hosts WHERE id=?', job.hostId)
              : undefined
            const hostDead = Boolean(job.hostId) && (!hostRow || hostRow.state === 'dead')
            if (archiveExists) {
              t.resumable = true
              t.archiveState = 'ready'
            } else if (result.resumable === false || hostDead || t.archiveState === 'failed') {
              t.resumable = false
              t.archiveState = 'failed'
            } else if (t.archiveState !== 'ready') {
              t.resumable = undefined
              t.archiveState = 'pending'
            }
          } else if (result.resumable !== undefined) {
            t.resumable = result.resumable
            if (!result.resumable) t.archiveState = 'failed'
          }
          t.usage = usageForResume(result)
          const rejectWriterSuccess =
            (willVerifyWriter && writerVerifyMismatch) || (willVerifyStrictCas && !casPrep.ok)
          t.expected = rejectWriterSuccess ? undefined : result.checkpoint
          t.verifiedDigest =
            willVerifyWriter && !rejectWriterSuccess ? result.verifiedDigest : undefined
          delete t.needsReverify
          if (isGitWriterWithCkpt && casPrep.proofs.size > 0) {
            this.recordAttemptCasRefs(job.attempt, casPrep.proofs)
          }
          const fault = result.fault
          const recoverable =
            fault &&
            ['limit', 'quota', 'auth', 'billing', 'overload', 'transport', 'host_lost'].includes(
              fault,
            )
          this.updateWindows(winJob, result, cfg)
          if (
            recoverable &&
            !result.localBackpressure &&
            fault !== 'host_lost' &&
            (!job.repo.network || !['limit', 'overload'].includes(fault))
          )
            this.cool(job, result)
          if (result.uncertain) {
            if (this.isDependentAttemptStaleInTx(t, job)) this.clearObsoleteReviewFields(t, true)
            this.persist(t, 'reconcile', result.reason)
            return true
          }
          // A late cancellation, recoverable fault or stale dependency cannot replay a deadline.
          const timedOut = result.stopReason === 'deadline_exceeded'
          if (t.phase === 'cancelling' || result.stopReason === 'user_cancelled' ||
              (!job.workspace.writer && (timedOut || result.stopReason === 'engine_interrupted'))) {
            if (this.isDependentAttemptStaleInTx(t, job)) this.clearObsoleteReviewFields(t, true)
            const cancelled = !timedOut && (t.phase === 'cancelling' || result.stopReason === 'user_cancelled')
            this.persist(t, cancelled ? 'cancelled' : 'failed', result.stopReason)
            this.release(t)
            return true
          }
          // P1-02: Retain only the isolated copy workspace lease until accept/GC; ALWAYS release
          // the origin directory path/inode leases once any non-uncertain attempt finishes (including
          // blocked/verification_mismatch/failed) so subsequent Copy Writers are never locked out!
          if (job.workspace.kind === 'copy')
            this.exec(
              'DELETE FROM leases WHERE holder=? AND k IN (?,?)',
              t.id,
              'path:' + job.workspace.origin,
              'inode:' + job.workspace.originIdentity,
            )
          // P0-02 & P1-02: Workspace mutated between `verifyResult()` and final `checkpoint()` ->
          // NEVER enter `succeeded`; record unified `WORKSPACE_CHANGED_AFTER_VERIFICATION`!
          if (willVerifyWriter && writerVerifyMismatch) {
            if (this.isDependentAttemptStaleInTx(t, job)) this.clearObsoleteReviewFields(t)
            this.persist(
              t,
              'blocked',
              result.reason && result.reason.includes('WORKSPACE_CHANGED_AFTER_VERIFICATION')
                ? result.reason
                : 'WORKSPACE_CHANGED_AFTER_VERIFICATION: verified digest missing or does not match checkpoint',
            )
            return true
          }
          // P1-02 & A4: Missing/corrupt required Git CAS object -> NEVER enter `succeeded`;
          // preserve writer workspace and transition to `blocked` with `CAS_INTEGRITY_FAILED`!
          if (willVerifyStrictCas && !casPrep.ok) {
            if (this.isDependentAttemptStaleInTx(t, job)) this.clearObsoleteReviewFields(t)
            this.persist(t, 'blocked', casPrep.reason)
            return true
          }
          // Round 21 P1-01 & P1-04: Fence incompatible historical resume attempts (including child
          // writers) and mismatched resume bindings BEFORE allowing `succeeded`!
          if (t.spec.resume) {
            const finishResumeCheck = this.inspectOutstandingResumeJob(t, job, {
              checkArchive: false,
            })
            if (!finishResumeCheck.ok) {
              this.persist(t, 'blocked', finishResumeCheck.reason)
              return true
            }
          }
          // P1 #5, R19 P1 #1 + P2 #3, R20 P1-02 + P2-01 + P2-02:
          // Validate coordinator_review dependency freshness BEFORE `cost_review` return so a
          // stale priced review NEVER retains its stale summary/ref/workspace binding in `query()`
          // or post-receipt continuation! For legacy pre-upgrade reviews missing `depSnapshots`,
          // parse ONLY the trailing generated `{"evidence":...}` line (skipping optional trailing
          // continuation) so user-submitted goal lines can never shadow generated evidence!
          const depStale = this.isDependentAttemptStaleInTx(t, job)
          if (depStale) {
            this.clearObsoleteReviewFields(t)
          }
          if (isWriterCheckpointMismatch) {
            t.summary = undefined
          }
          if (
            job.endpoint.pricing &&
            this.row('SELECT fault FROM health WHERE k=?', 'e:' + job.source)?.fault ===
              'cost_review'
          ) {
            this.persist(t, 'blocked', 'Verify provider charge before retry')
            return true
          }
          if (timedOut || result.stopReason === 'engine_interrupted') {
            this.persist(t, 'failed', result.stopReason)
            return true
          }
          if (depStale && fault !== 'policy') {
            this.persist(t, 'queued', 'Dependency updated during execution; re-running task')
            return true
          }
          if (fault) {
            this.persist(
              t,
              recoverable && t.tries < cfg.maxAttempts
                ? 'queued'
                : fault === 'policy'
                  ? 'blocked'
                  : 'failed',
              fault,
            )
            return true
          }
          if (!result.verified || (result.deniedOps ?? 0) > 0) {
            if (result.reason && result.reason.startsWith('WRITER_CHECKPOINT_MISMATCH:')) {
              t.summary = undefined
              this.persist(t, 'blocked', result.reason)
            } else {
              this.persist(t, 'blocked', 'Missing verification')
            }
            return true
          }
          if (t.spec.workflow === 'plan' && t.node.id === 'planner') {
            if (t.spec.resume) {
              this.persist(
                t,
                'blocked',
                'RESUME_INCOMPATIBLE: resume requires single read-only workflow',
              )
              return true
            }
            try {
              const nodes = children(result.answer, t.spec, cfg.maxNodes),
                rev = reviewNode(nodes, t.spec.context),
                planNodes = [...nodes, rev],
                router = new Router(cfg)
              for (const n of planNodes) {
                const model = n.model ?? t.spec.model
                const rawCandidates = router.candidates(
                  t.spec,
                  n.role,
                  0,
                  0,
                  undefined,
                  model,
                  undefined,
                  n.access,
                )
                const validCandidates = validateNodeGeminiCandidates(
                  n,
                  planNodes,
                  Boolean(t.spec.resume),
                  rawCandidates,
                  cfg.sources,
                  model,
                )
                check(
                  validCandidates.length,
                  explainIncompatibility(cfg, t.spec, n.role, model, n.access) ||
                    'No authorized worker',
                )
              }
              for (const n of nodes)
                this.create(
                  t.run,
                  t.spec,
                  n,
                  t.id,
                  t.pinned,
                  t.pinned ? securityFingerprint(job.repo, job.endpoint, n.access === 'rw') : undefined,
                )
              this.create(
                t.run,
                t.spec,
                rev,
                t.id,
                t.pinned,
                t.pinIdentity,
              )
            } catch (err) {
              const msg = err instanceof Error ? err.message : ''
              this.persist(
                t,
                'blocked',
                msg.includes('GEMINI_CONTEXT_REQUIRED') ||
                  msg.includes('GEMINI_CONTEXT_WRITER_REQUIRED')
                  ? msg
                  : 'Invalid or unauthorized delegation',
              )
              return true
            }
          }
          if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
            const deps = this.depTasks(t.run, t.node.deps, { spec: t.spec })
            let review
            try {
              review = reviewAnswer.parse(parseDecision(result.answer))
            } catch {
              this.persist(t, 'blocked', 'Malformed review')
              return true
            }
            t.summary = clip(review.summary, 120)
            if (review.decision === 'blocked') {
              this.persist(t, 'blocked', 'Coordinator blocked')
              return true
            }
            if (review.decision === 'approve' && !deps.every(good)) {
              this.persist(t, 'blocked', 'Unverified approval')
              return true
            }
            if (review.decision === 'revise') {
              const fixes = review.fixes,
                redo = new Set(Object.keys(fixes))
              if (
                !redo.size ||
                (t.rounds ?? 0) >= cfg.maxReviewRounds ||
                [...redo].some((k) => !deps.some((d) => d.node.id === k)) ||
                deps.some(
                  (d) =>
                    !good(d) &&
                    !(d.phase === 'failed' && d.reason === 'task') &&
                    d.reason !== 'Dependency failed',
                )
              ) {
                this.persist(t, 'blocked', 'Invalid or exhausted review cycle')
                return true
              }
              for (let n = 0; n < deps.length; n++) {
                const size = redo.size
                for (const d of deps) if (d.node.deps.some((p) => redo.has(p))) redo.add(d.node.id)
                if (size === redo.size) break
              }
              if (deps.some((d) => !good(d) && !redo.has(d.node.id))) {
                this.persist(t, 'blocked', 'Unaddressed failed worker')
                return true
              }
              const explicitFixes = new Set(Object.keys(fixes))
              const strictReviseDescendants = new Set<string>()
              const revAdj = new Map<string, string[]>()
              for (const d of deps) {
                for (const p of d.node.deps) {
                  let list = revAdj.get(p)
                  if (!list) {
                    list = []
                    revAdj.set(p, list)
                  }
                  list.push(d.node.id)
                }
              }
              const bfs: string[] = [...explicitFixes]
              for (let i = 0; i < bfs.length; i++) {
                for (const childId of revAdj.get(bfs[i]) ?? []) {
                  if (!strictReviseDescendants.has(childId)) {
                    strictReviseDescendants.add(childId)
                    bfs.push(childId)
                  }
                }
              }
              for (const d of deps)
                if (redo.has(d.node.id)) {
                  if (strictReviseDescendants.has(d.node.id)) {
                    this.clearObsoleteReviewFields(d)
                  }
                  d.input = fixes[d.node.id] ?? 'Review the updated dependencies again.'
                  this.persist(d, 'queued', 'Coordinator requested revision')
                }
              t.rounds = (t.rounds ?? 0) + 1
              t.work = undefined
              this.persist(t, 'queued', 'Await revised evidence')
              return true
            }
          }
          for (const group of [
            accountKey(job.repo, job.endpoint),
            'e:' + job.source,
            ...job.endpoint.groups.map((g) => 'g:' + g),
          ])
            this.exec('DELETE FROM health WHERE k=? AND until_ms<=?', group, Date.now())
          this.persist(t, 'succeeded')
          return true
        })
      } catch (e) {
        if (e instanceof CasStatMutatedError && throwOnCasStatMutated) throw e
        if (e instanceof CasStatMutatedError && casAttempt < 2) continue
        if (e instanceof CasStatMutatedError) {
          return this.tx(() => {
            const t = this.task(job.task)
            if (t.ref !== job.attempt || t.epoch !== job.epoch || !active(t)) return false
            if (
              !this.exec(
                "UPDATE attempts SET closed=1,outcome='cas_integrity_failed' WHERE id=? AND closed=0",
                job.attempt,
              ).changes
            )
              return false
            const winJob = this.consumeClosingWindowJobInTx(job)
            this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", job.attempt)
            this.settle(job, result)
            const hadWinLease = Boolean(
              this.row(
                "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
                job.attempt,
              ),
            )
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
            if (hadWinLease) this.releaseWindowBurstOnAttemptClose(job.attempt, winJob, cfg)
            t.summary = summary
            t.changes = result.changes
            t.usage = usageForResume(result)
            t.expected = undefined
            if (this.isDependentAttemptStaleInTx(t, job)) this.clearObsoleteReviewFields(t)
            this.persist(
              t,
              'blocked',
              'CAS_INTEGRITY_FAILED: checkpoint CAS object mutated concurrently during commit',
            )
            return true
          })
        }
        throw e
      }
    }
    return false
  }
  release(t: Task) {
    this.exec('DELETE FROM leases WHERE holder=?', t.id)
  }
  // R39 P1-05 & R40 P1-03/P1-04: Settle an open attempt carrying a durable terminal result on an
  // already-inactive (`blocked` or `cancelled`) task:
  // - ALWAYS closes the attempt, settles actual billing/usage (never substituting unconfirmed
  //   reservations on `result.uncertain`!), and applies provider window + cooldown feedback.
  // - Updates writer `t.expected` / `t.changes` / `t.usage` so a blocked writer retrying later
  //   matches its real workspace checkpoint digest.
  // - Escalates `result.uncertain` (or writer missing checkpoint) to `reconcile` AFTER settling
  //   durable billing & feedback, preserving `t.id`'s workspace lease until operator confirmation.
  private isWriterBaselineDriftReason(reason: unknown): boolean {
    if (typeof reason !== 'string') return false
    return (
      reason.includes('UNVERIFIABLE_ALLOCATION') ||
      reason.includes('COPY_BASELINE_CORRUPT') ||
      reason.includes('COPY_BASELINE_MISSING') ||
      reason.includes('COPY_BASELINE_INVALID') ||
      reason.includes('WRITER_GIT_STATE_CHANGED')
    )
  }
  settleInactiveAttempt(job: Job, result: Outcome, cfg: Config): boolean {
    return this.tx(() => {
      const t = this.task(job.task)
      if (!['blocked', 'cancelled'].includes(t.phase)) return false
      const openRow = this.row(
        'SELECT closed FROM attempts WHERE id=? AND task=?',
        job.attempt,
        job.task,
      ) as { closed: number } | undefined
      if (!openRow || openRow.closed !== 0) return false
      result = settlementOutcome(job, result)
      Object.assign(t, details(result))
      const winJob = this.consumeClosingWindowJobInTx(job)
      const isLocalBackpressure = Boolean(result.localBackpressure && !result.uncertain)
      const isPreDispatch = Boolean(
        result.prepareFailed || result.fault === 'environment_changed' || isLocalBackpressure,
      )
      const outcome = result.prepareFailed
        ? 'prepare_failed'
        : isLocalBackpressure
          ? 'local_backpressure'
          : result.fault || (t.phase === 'cancelled' ? 'cancelled' : 'completed')
      if (
        !this.exec(
          'UPDATE attempts SET closed=1,outcome=? WHERE id=? AND closed=0',
          outcome,
          job.attempt,
        ).changes
      ) {
        return false
      }
      this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", job.attempt)
      const hadWinLease = Boolean(
        this.row(
          "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
          job.attempt,
        ),
      )
      if (isPreDispatch) {
        for (const b of this.rows('SELECT * FROM reserved WHERE attempt=?', job.attempt)) {
          this.exec('UPDATE funds SET held=held-? WHERE k=?', b.amount, b.k)
        }
        this.exec(
          'UPDATE actions SET state=?,detail=?,at=? WHERE attempt=?',
          outcome,
          result.reason ?? '',
          Date.now(),
          job.attempt,
        )
        this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
        if (hadWinLease) this.releaseWindowBurstOnAttemptClose(job.attempt, winJob, cfg)
        if (isLocalBackpressure) {
          t.tries = Math.max(0, t.tries - 1)
        }
      } else {
        this.settle(job, result)
        this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
        this.updateWindows(winJob, result, cfg)
        const fault = result.fault
        if (
          fault &&
          !result.localBackpressure &&
          ['limit', 'quota', 'auth', 'billing', 'overload', 'transport'].includes(fault) &&
          (!job.repo.network || !['limit', 'overload'].includes(fault))
        ) {
          this.cool(job, result)
        }
      }
      if (!isPreDispatch) {
        if (result.usageCumulative || result.usageReliable === false) t.usage = usageForResume(result)
        if (job.workspace.writer) {
          if (result.checkpoint) {
            t.expected = result.checkpoint
            t.changes = result.changes
          } else {
            t.expected = undefined
          }
        }
      }
      if (result.session) t.session = result.session
      // R52 P1-04: Share baseline-drift reconciliation classification between active `finish()`
      // and inactive `settleInactiveAttempt()` so blocked/cancelled writers preserve `t.work` and
      // workspace/origin leases in `reconcile` on `COPY_BASELINE_*` / `WRITER_GIT_STATE_CHANGED`!
      const isBaselineDrift = Boolean(
        job.workspace.writer && result.prepareFailed && this.isWriterBaselineDriftReason(result.reason),
      )
      const needsReconcile =
        Boolean(result.uncertain) ||
        isBaselineDrift ||
        (!isPreDispatch && Boolean(job.workspace.writer && !result.checkpoint))
      if (needsReconcile) {
        t.ref = job.attempt
        this.exec(
          "UPDATE actions SET state='uncertain',detail=?,at=? WHERE attempt=?",
          result.reason ?? 'Inactive task attempt ended with uncertain operations or missing snapshot',
          Date.now(),
          job.attempt,
        )
        this.persist(
          t,
          'reconcile',
          result.reason ?? 'Inactive task attempt needs reconciliation',
        )
        return true
      }
      this.exec(
        'UPDATE tasks SET data=? WHERE id=?',
        JSON.stringify({ ...t, spec: undefined }),
        t.id,
      )
      // R41 P2-11: Maintain `reader_view_refs` when inactive writer settlement updates `t.expected`!
      this.syncWriterReaderViewRefInTx(t)
      if (t.phase === 'cancelled' || !t.work?.writer) {
        this.release(t)
      } else if (job.workspace.kind === 'copy') {
        this.exec(
          'DELETE FROM leases WHERE holder=? AND k IN (?,?)',
          t.id,
          'path:' + job.workspace.origin,
          'inode:' + job.workspace.originIdentity,
        )
      }
      return true
    })
  }
  reconcile(j: Job, preRecovered?: RecoveredAllocation) {
    // R40 P2-11: When the caller didn't pre-recover off-thread, perform Copy manifest / Git
    // worktree recovery BEFORE acquiring SQLite's `BEGIN IMMEDIATE` write lock!
    let recovered = preRecovered
    if (recovered === undefined) {
      const preTask = this.task(j.task)
      const preOutbox = this.row(
        'SELECT state FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string } | undefined
      if (
        preTask.phase === 'reconcile' &&
        preTask.ref === j.attempt &&
        preTask.epoch === j.epoch &&
        preOutbox?.state === 'preparing' &&
        !(preTask.work && preTask.work.writer && preTask.work.kind !== 'preparing')
      ) {
        recovered = recoverAllocatedWorkspace(j.repo, j.attempt, j.task)
      }
    }
    let removeReceiptAfterCommit = false
    const res = this.tx(() => {
      const t = this.task(j.task)
      check(
        t.phase === 'reconcile' && t.ref === j.attempt && t.epoch === j.epoch,
        'Stale reconciliation',
      )
      const outboxRow = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      const isPreparing = outboxRow?.state === 'preparing'
      // R39 P1-03 & R40 P2-11: For preparing attempts, apply pre-probed ownership recovery
      // transactionally (zero heavy FS/Git under lock!), refuse closure while unverifiable, clear
      // placeholder `preparing` leases if confirmed absent, and refund proven-unstarted reservations!
      if (isPreparing) {
        if (t.work && t.work.writer && t.work.kind !== 'preparing') {
          removeReceiptAfterCommit = true
        } else {
          check(
            recovered !== undefined,
            'UNVERIFIABLE_ALLOCATION: missing pre-probed workspace recovery result',
          )
          check(
            recovered.state !== 'unverifiable',
            'UNVERIFIABLE_ALLOCATION: cannot reconcile preparing attempt while workspace remains unverifiable (' +
              (recovered.state === 'unverifiable' ? recovered.reason : '') +
              ')',
          )
          if (recovered.state === 'found') {
            t.work = recovered.workspace
            removeReceiptAfterCommit = recovered.hasReceipt
          } else if (t.work?.kind === 'preparing') {
            delete t.work
          }
        }
      }
      // R49 P1-03 & R50 P1-08: Refund proven-unstarted attempts cleanly for BOTH `preparing` AND
      // `pending` outbox states with ZERO USD charge — and NEVER swallow operational FS probe
      // errors (let them roll back the transaction so reconciliation stays retryable instead of
      // falsely charging the full pricing reserve!).
      const provenUnstarted =
        outboxRow?.state === 'preparing' || outboxRow?.state === 'pending'
          ? this.isAttemptProvenUnstarted(j.attempt, outboxRow.state, outboxRow.job)
          : false
      if (provenUnstarted) {
        const winJob = this.consumeClosingWindowJobInTx(j)
        const msg = isPreparing
          ? 'Operator reconciled unstarted preparing attempt'
          : 'Operator reconciled unstarted pending attempt'
        this.closeAndRefundUnstartedAttemptInTx(j.attempt, 'abandoned', msg, Date.now(), winJob)
        this.release(t)
        this.persist(t, 'cancelled', msg)
        return { task: t.id, state: 'cancelled', preserved: t.work?.path }
      }
      let winJob = j
      if (
        this.exec(
          "UPDATE attempts SET closed=1,outcome='abandoned' WHERE id=? AND closed=0",
          j.attempt,
        ).changes
      ) {
        winJob = this.consumeClosingWindowJobInTx(j)
        this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", j.attempt)
        this.settle(j, { answer: '', uncertain: true })
      }
      const hadWinLease = Boolean(
        this.row(
          "SELECT 1 FROM leases WHERE holder=? AND bucket LIKE 'window:%:' LIMIT 1",
          j.attempt,
        ),
      )
      this.exec('DELETE FROM leases WHERE holder=?', j.attempt)
      if (hadWinLease) this.releaseWindowBurstOnAttemptClose(j.attempt, winJob)
      this.release(t)
      this.persist(t, 'cancelled', 'Operator verified stopped attempt')
      return { task: t.id, state: 'cancelled', preserved: t.work?.path }
    })
    if (removeReceiptAfterCommit) removeAllocReceipt(j.attempt)
    return res
  }
  control(a: Control, reserved?: { key: string; digest: string }) {
    const reqKey = 'control:' + a.key
    const reqDigest = hash(stable(a))
    // P1-06, P1-03 & P2-01: Check request idempotency BEFORE any quarantine restore side effect!
    // Replayed completed retry requests immediately return cached response without aborting new GC batches!
    if (!reserved && a.op === 'retry') {
      const priorReq = this.row('SELECT digest, response, status FROM requests WHERE k=?', reqKey)
      if (priorReq) {
        check(priorReq.digest === reqDigest, 'Idempotency conflict')
        check(
          priorReq.status !== 'pending' && priorReq.response != null,
          'Operation already in progress for key ' + reqKey,
        )
        return JSON.parse(priorReq.response)
      }
      const runPre = this.row('SELECT * FROM runs WHERE id=?', a.target)
      const livePubPre = runPre
        ? this.row(
            "SELECT id, state FROM integrations WHERE run=? AND state IN ('publishing','reconcile') LIMIT 1",
            runPre.id,
          )
        : undefined
      if (runPre && runPre.epoch === a.epoch && !livePubPre) {
        const tasksPre = this.all(runPre.id)
        for (const t of tasksPre) {
          if (!['failed', 'blocked'].includes(t.phase) || t.workspaceReleasedAt) continue
          const rec = this.activeWorkspaceReclaim(t.id)
          if (!rec) continue
          if (rec.state === 'quarantined') {
            if (rec.batch_id) {
              const batchRow = this.row('SELECT state FROM gc_batches WHERE id=?', rec.batch_id)
              if (batchRow && ['all_verified', 'quarantining', 'restoring'].includes(batchRow.state)) {
                throw Error(
                  'WORKSPACE_RECLAIM_BUSY: task workspace GC batch is momentarily busy (' +
                    batchRow.state +
                    '); retry shortly',
                )
              }
              check(
                !batchRow || !['deletion_committed', 'reconcile', 'completed'].includes(batchRow.state),
                'WORKSPACE_RECLAIM_ACTIVE: task workspace GC batch is in irreversible state (' +
                  (batchRow?.state ?? 'unknown') +
                  ') and cannot be retried',
              )
              const upd = this.exec(
                "UPDATE gc_batches SET state='restoring',updated=? WHERE id=? AND state='quarantined'",
                Date.now(),
                rec.batch_id,
              )
              check(
                upd.changes === 1,
                'WORKSPACE_RECLAIM_BUSY: task workspace GC batch state changed concurrently; retry shortly',
              )
              const batchMembers = this.rows(
                "SELECT * FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified')",
                rec.batch_id,
              ) as GcReclaimRow[]
              let allDone = true
              let targetRestored = false
              for (const m of batchMembers) {
                const res = safeRestoreQuarantinedWorkspace(this, m)
                if (m.task === t.id) targetRestored = res === 'restored'
                if (res !== 'restored') allDone = false
              }
              const remaining =
                this.row(
                  "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified','deleting')",
                  rec.batch_id,
                )?.n ?? 0
              if (remaining === 0) {
                this.exec(
                  "UPDATE gc_batches SET state='aborted',updated=? WHERE id=? AND state='restoring'",
                  Date.now(),
                  rec.batch_id,
                )
              }
              check(
                targetRestored && allDone,
                'WORKSPACE_RECLAIM_CONFLICT: failed to restore quarantined batch for retry',
              )
            } else {
              const restored = safeRestoreQuarantinedWorkspace(this, rec)
              check(
                restored === 'restored',
                'WORKSPACE_RECLAIM_CONFLICT: failed to restore quarantined workspace for retry (' +
                  restored +
                  ')',
              )
            }
          } else {
            throw Error(
              'WORKSPACE_RECLAIM_ACTIVE: task workspace is in GC state (' +
                rec.state +
                ') and cannot be retried',
            )
          }
        }
      }
    }
    const execControl = () => {
      const run = this.row('SELECT * FROM runs WHERE id=?', a.target)
      check(run && run.epoch === a.epoch, 'Unknown run or stale epoch')
      // P0-01: Respect irreversible integration publish/reconcile state machine!
      if (['adopt', 'cancel', 'retry', 'accept'].includes(a.op)) {
        const livePub = this.row(
          "SELECT id, state FROM integrations WHERE run=? AND state IN ('publishing','reconcile') LIMIT 1",
          run.id,
        )
        check(
          !livePub,
          'INTEGRATION_IN_PROGRESS: cannot ' +
            a.op +
            ' run while integration ' +
            livePub?.id +
            ' is in irreversible state (' +
            livePub?.state +
            ')',
        )
      }
      const tasks = this.all(run.id)
      if (a.op === 'adopt') this.exec('UPDATE runs SET epoch=epoch+1 WHERE id=?', run.id)
      if (a.op === 'pause' || a.op === 'resume')
        this.exec('UPDATE runs SET paused=? WHERE id=?', a.op === 'pause' ? 1 : 0, run.id)
      if (a.op === 'accept') check(tasks.every(good), 'Incomplete run')
      if (a.op === 'retry') {
        const retryable = tasks.filter(
          (t) => (t.phase === 'failed' || t.phase === 'blocked') && !t.workspaceReleasedAt,
        )
        check(
          retryable.length > 0,
          tasks.some(
            (t) => (t.phase === 'failed' || t.phase === 'blocked') && t.workspaceReleasedAt,
          )
            ? 'WORKSPACE_RECLAIMED: task workspace was reclaimed by GC and cannot be retried'
            : 'No retryable task',
        )
        for (const t of retryable) {
          // R38 P1-02: Refuse to requeue a task that still has an open attempt pending ownership
          // recovery (avoiding violating `one_live` unique live-attempt constraint!).
          check(
            !this.row('SELECT 1 FROM attempts WHERE task=? AND closed=0 LIMIT 1', t.id),
            'ATTEMPT_STILL_OPEN: task still has an open attempt pending recovery; retry shortly',
          )
          const activeRec = this.activeWorkspaceReclaim(t.id)
          check(
            !activeRec,
            'WORKSPACE_RECLAIM_ACTIVE: task workspace is in GC state (' +
              (activeRec?.state ?? 'unknown') +
              ')',
          )
          if (
            t.work?.writer &&
            t.work.kind !== 'preparing' &&
            t.work.path.startsWith(state + sep)
          ) {
            check(
              existsSync(t.work.path),
              'WORKSPACE_RECLAIMED: task workspace path is missing and cannot be retried',
            )
          }
          if (t.spec.resume) {
            check(
              this.isResumeEligibleTask(t),
              'RESUME_INCOMPATIBLE: resume requires single read-only workflow',
            )
            if (!t.resumeFrom || !t.resumeSession || !t.resumeSource) {
              const resolved = this.resolveLegacyResumeSnapshotInTx(t)
              check(resolved.ok, resolved.ok ? '' : resolved.reason)
              Object.assign(t, resolved.snap)
            }
            const prior = this.task(t.spec.resume)
            const resumeRef = t.resumeFrom!
            const resumeSession = t.resumeSession!
            const archiveReady =
              Boolean(resumeRef) &&
              Boolean(resumeSession) &&
              existsSync(join(dir(resumeRef), 'native-session')) &&
              (prior.ref !== resumeRef ||
                prior.archiveState === 'ready' ||
                prior.resumable === true)
            check(
              archiveReady,
              'SESSION_ARCHIVE_UNAVAILABLE: native session archive is not ready or failed',
            )
          }
        }
      }
      const retriedNodeIds = new Set<string>()
      if (a.op === 'retry') {
        for (const t of tasks) {
          if (['failed', 'blocked'].includes(t.phase) && !t.workspaceReleasedAt) {
            retriedNodeIds.add(t.node.id)
          }
        }
      }
      const anyPlanWorkerRetried =
        a.op === 'retry' &&
        tasks.some(
          (t) =>
            retriedNodeIds.has(t.node.id) &&
            !(t.spec.workflow === 'plan' && t.node.id === reviewId),
        )
      // R24 P1-02 & R26 P2-01: Compute strict transitive downstream membership independently of
      // `retriedNodeIds` so even a directly retried descendant (e.g. `W2` when both `W1` and `W2`
      // are retried from REVERIFY_REQUIRED) has its obsolete evidence scrubbed while preserving
      // writer workspace & checkpoint fields!
      const strictDescendants = new Set<string>()
      if (retriedNodeIds.size > 0) {
        const revAdj = new Map<string, string[]>()
        for (const t of tasks) {
          if (t.spec.workflow === 'plan' && t.node.id === reviewId) continue
          for (const depId of t.node.deps) {
            let list = revAdj.get(depId)
            if (!list) {
              list = []
              revAdj.set(depId, list)
            }
            list.push(t.node.id)
          }
        }
        const bfs: string[] = [...retriedNodeIds]
        for (let i = 0; i < bfs.length; i++) {
          for (const childId of revAdj.get(bfs[i]) ?? []) {
            if (!strictDescendants.has(childId)) {
              strictDescendants.add(childId)
              bfs.push(childId)
            }
          }
        }
      }
      for (const t of tasks) {
        if (a.op === 'cancel' && !['reconcile', 'accepted'].includes(t.phase)) {
          delete t.needsReverify
          // R38 P1-02 & R41 P1-04: Preserve `'cancelling'` while ANY open attempt remains AND align
          // `t.ref` to that open attempt so `finish()` never rejects historical blocked tasks on a
          // stale/missing reference!
          const openAttempt = this.row(
            'SELECT id FROM attempts WHERE task=? AND closed=0 LIMIT 1',
            t.id,
          ) as { id: string } | undefined
          if (active(t) || openAttempt) {
            if (openAttempt) t.ref = openAttempt.id
            this.persist(t, 'cancelling')
          } else {
            this.persist(t, 'cancelled')
            this.release(t)
          }
        }
        if (a.op === 'accept') {
          delete t.needsReverify
          this.persist(t, 'accepted')
          this.release(t)
        }
        if (a.op === 'retry' && retriedNodeIds.has(t.node.id)) {
          delete t.needsReverify
          t.preClaimRetries = 0
          t.preClaimNotBefore = undefined
          t.input = a.input
          t.epoch = (t.epoch ?? 0) + 1
          if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
            if (anyPlanWorkerRetried) this.clearObsoleteReviewFields(t)
            else t.work = undefined
          } else if (strictDescendants.has(t.node.id)) {
            this.clearObsoleteReviewFields(t)
          }
          this.persist(t, 'queued')
        } else if (a.op === 'retry' && strictDescendants.has(t.node.id)) {
          if (t.phase === 'succeeded') {
            // R25 P1-02: Preserve writer workspace & checkpoint digest (`t.work` & `t.expected`)
            // as integrity fences via `clearObsoleteReviewFields(t)`, while scrubbing approval
            // evidence and requeuing downstream tasks!
            this.clearObsoleteReviewFields(t)
            this.persist(t, 'queued', 'Upstream dependency retried; re-running dependent task')
          } else if (t.phase === 'reconcile') {
            // R25 P2-01: Preserve writer workspace, checkpoint digest, AND reconcile attempt ref!
            this.clearObsoleteReviewFields(t, true)
            this.statement('UPDATE tasks SET data=? WHERE id=?').run(
              JSON.stringify({ ...t, spec: undefined }),
              t.id,
            )
          } else if (
            ['queued', 'waiting'].includes(t.phase) &&
            (t.summary !== undefined ||
              t.changes !== undefined ||
              t.ref !== undefined ||
              t.session !== undefined ||
              t.resumable !== undefined ||
              t.archiveState !== undefined ||
              t.verifiedDigest !== undefined ||
              t.needsReverify !== undefined ||
              (t.node.access !== 'rw' && t.work !== undefined))
          ) {
            this.clearObsoleteReviewFields(t)
            this.statement('UPDATE tasks SET data=? WHERE id=?').run(
              JSON.stringify({ ...t, spec: undefined }),
              t.id,
            )
          }
        } else if (
          anyPlanWorkerRetried &&
          t.spec.workflow === 'plan' &&
          t.node.id === reviewId &&
          t.phase === 'succeeded'
        ) {
          // R23 P1-04: Invalidate and requeue a previously succeeded coordinator_review whenever
          // any reviewed plan worker (e.g. a migrated Copy writer blocked for REVERIFY_REQUIRED)
          // is retried, while leaving the separate verify-only `reverify` workflow untouched!
          this.clearObsoleteReviewFields(t)
          this.persist(t, 'queued', 'Worker retried; re-running review')
        } else if (
          anyPlanWorkerRetried &&
          t.spec.workflow === 'plan' &&
          t.node.id === reviewId &&
          t.phase === 'reconcile'
        ) {
          // R24 P2-05: Scrub obsolete review evidence on an existing reconcile review while
          // preserving its attempt reference and reconcile phase!
          this.clearObsoleteReviewFields(t, true)
          this.statement('UPDATE tasks SET data=? WHERE id=?').run(
            JSON.stringify({ ...t, spec: undefined }),
            t.id,
          )
        } else if (
          anyPlanWorkerRetried &&
          t.spec.workflow === 'plan' &&
          t.node.id === reviewId &&
          ['queued', 'waiting'].includes(t.phase) &&
          (t.work !== undefined ||
            t.summary !== undefined ||
            t.ref !== undefined ||
            t.changes !== undefined ||
            t.session !== undefined ||
            t.resumable !== undefined ||
            t.archiveState !== undefined ||
            t.expected !== undefined ||
            t.verifiedDigest !== undefined)
        ) {
          this.clearObsoleteReviewFields(t)
          this.statement('UPDATE tasks SET data=? WHERE id=?').run(
            JSON.stringify({ ...t, spec: undefined }),
            t.id,
          )
        }
      }
      this.event(tasks[0], a.op)
      return { run: run.id, epoch: a.epoch + Number(a.op === 'adopt'), op: a.op }
    }
    return this.tx(() => {
      if (reserved) {
        check(reserved.key === reqKey && reserved.digest === reqDigest, 'Idempotency conflict')
        const result = execControl()
        const upd = this.exec(
          "UPDATE requests SET response=?,status='completed' WHERE k=? AND digest=? AND status='pending'",
          JSON.stringify(result),
          reserved.key,
          reserved.digest,
        )
        check(upd.changes === 1, 'Idempotency reservation missing or conflicted')
        return result
      }
      return this.once(reqKey, a, execControl)
    })
  }
  query(a: Query) {
    if (!a.run)
      return { runs: this.rows('SELECT id,epoch,paused FROM runs ORDER BY created DESC LIMIT 25') }
    const r = this.row('SELECT * FROM runs WHERE id=?', a.run)
    check(r, 'Unknown run')
    const tasks = this.all(r.id).filter((t) => !a.targets?.length || a.targets.includes(t.id))
    check(
      tasks.length && (!a.targets?.length || tasks.length === new Set(a.targets).size),
      'Unknown task',
    )
    const seq = this.last(r.id),
      ended = tasks.filter((t) => finished.includes(t.phase))
    const changed = new Set(
      this.rows('SELECT DISTINCT task FROM events WHERE run=? AND seq>?', r.id, a.after).map(
        (row) => row.task,
      ),
    )
    const ready = ended.filter((t) => changed.has(t.id))
    const complete = ended.length === tasks.length
    const report =
      complete && tasks.find((t) => t.spec.workflow === 'plan' && t.node.id === reviewId)
    const summaries = fill(
      ready.map((t) => (report && t.id === report.id ? '' : t.summary || '')),
      report ? 40 : 160,
    )
    return {
      run: r.id,
      epoch: r.epoch,
      seq,
      ...(report ? { summary: report.summary, reviewRounds: report.rounds ?? 0 } : {}),
      paused: !!r.paused,
      complete,
      state: complete
        ? tasks.every(good)
          ? 'succeeded'
          : ended.find((t) => !good(t))?.phase
        : 'running',
      ...(!complete ? { next: { after: seq, ms: 30000 } } : {}),
      ready: ready.map((t, i) => ({
        task: t.id,
        name: t.node.id,
        state: t.phase,
        reason: t.reason,
        ref: t.ref,
        ...(!good(t) && t.stopReason ? { stopReason: t.stopReason } : {}),
        ...(!good(t) && t.recoveryHint ? { recoveryHint: t.recoveryHint } : {}),
        ...(t.possiblyExternal && t.externalEvidence && !good(t) ? { externalEvidence: t.externalEvidence } : {}),
        ...(t.resumable === false ? { resumable: false } : {}),
        summary: summaries[i],
      })),
      pending: tasks
        .filter((t) => !finished.includes(t.phase))
        .map((t) => ({ task: t.id, state: t.phase, ref: t.ref })),
    }
  }
  ps(
    cfg: Config,
    q: PsQuery,
    liveSessions: ReadonlySet<string> = new Set(),
    hostTelemetry?: ReadonlyMap<string, { measuredMiB?: number; committedMiB?: number }>,
  ): PsSnapshot {
    const now = Date.now()
    const repoFilter = q.repo?.trim().toLowerCase() || ''
    const callerFilter = q.caller?.trim().toLowerCase() || ''
    const filtered = Boolean(repoFilter || callerFilter)
    const isFinishedPhase = (p: string) => finished.includes(p)
    const phaseRank = (p: string) =>
      p === 'running'
        ? 0
        : p === 'preparing'
          ? 1
          : p === 'cancelling'
            ? 2
            : p === 'queued'
              ? 3
              : p === 'waiting'
                ? 4
                : 10

    const hostRows = this.rows(
      `SELECT h.*,
        coalesce(hl.used, 0) AS used,
        (SELECT a.endpoint FROM host_attempts ha JOIN attempts a ON a.id=ha.attempt WHERE ha.host=h.id ORDER BY ha.rowid DESC LIMIT 1) AS last_source,
        (SELECT json_extract(rs.spec, '$.repo') FROM host_attempts ha JOIN attempts a ON a.id=ha.attempt JOIN tasks t ON t.id=a.task LEFT JOIN run_specs rs ON rs.run=t.run WHERE ha.host=h.id ORDER BY ha.rowid DESC LIMIT 1) AS last_repo
       FROM hosts h
       LEFT JOIN host_open_lanes hl ON hl.host = h.id
       WHERE h.state!='dead'
       ORDER BY h.created DESC`,
    ) as any[]
    let activeHosts = 0,
      idleHosts = 0,
      reservedMiB = 0
    const hosts: PsHostRow[] = hostRows.map((h) => {
      const used = Number(h.used ?? 0)
      const base = Number(h.base ?? 0)
      const extra = Number(h.extra ?? 0)
      const createdAt = Number(h.created ?? now)
      const rawState = String(h.state)
      // Match HostManager.reconcile(): non-draining hosts with zero open lanes are idle.
      const isIdle = rawState !== 'draining' && used === 0
      const effectiveState = isIdle ? 'idle' : rawState
      const mem = base + Math.max(0, used - 1) * extra
      if (isIdle) idleHosts++
      else activeHosts++
      reservedMiB += mem
      const width = Number(h.width ?? 1)
      const hardLimitMiB = base + Math.max(0, width - 1) * extra
      const tel = hostTelemetry?.get(String(h.id))
      return {
        id: String(h.id),
        state: effectiveState,
        used,
        width,
        writer: Boolean(h.writer),
        reservedMiB: mem,
        hardLimitMiB,
        ...(tel?.measuredMiB !== undefined ? { measuredMiB: tel.measuredMiB } : {}),
        ...(tel?.committedMiB !== undefined ? { committedMiB: tel.committedMiB } : {}),
        ...(typeof h.last_source === 'string' && h.last_source ? { source: h.last_source } : {}),
        ...(typeof h.last_repo === 'string' && h.last_repo ? { repo: h.last_repo } : {}),
        createdAt,
        ageMs: Math.max(0, now - createdAt),
      }
    })

    const buildCaller = (rm: any) => {
      if (!rm) return undefined
      const hasCaller = Boolean(
        rm.session ||
          rm.via ||
          rm.client ||
          rm.caller_cwd ||
          rm.caller_pid ||
          rm.caller_ppid ||
          rm.conversation_id ||
          rm.pane_id ||
          rm.remote,
      )
      if (!hasCaller) return undefined
      const via: CallerMeta['via'] =
        rm.via === 'mcp' || rm.via === 'cli' || rm.via === 'unknown' ? rm.via : 'unknown'
      const client =
        typeof rm.client === 'string' && rm.client
          ? rm.client
          : via === 'cli'
            ? 'omen-cli'
            : via === 'mcp'
              ? 'mcp'
              : 'unknown'
      return {
        via,
        client,
        ...(typeof rm.client_version === 'string' && rm.client_version
          ? { clientVersion: rm.client_version }
          : {}),
        ...(typeof rm.caller_cwd === 'string' && rm.caller_cwd ? { cwd: rm.caller_cwd } : {}),
        ...(typeof rm.caller_pid === 'number' && rm.caller_pid > 0 ? { pid: rm.caller_pid } : {}),
        ...(typeof rm.caller_ppid === 'number' && rm.caller_ppid > 0
          ? { ppid: rm.caller_ppid }
          : {}),
        ...(typeof rm.conversation_id === 'string' && rm.conversation_id
          ? { conversationId: rm.conversation_id }
          : {}),
        ...(typeof rm.pane_id === 'string' && rm.pane_id ? { paneId: rm.pane_id } : {}),
        ...(typeof rm.session === 'string' && rm.session ? { session: rm.session } : {}),
        remote: Boolean(rm.remote),
        connected: Boolean(typeof rm.session === 'string' && liveSessions.has(rm.session)),
      }
    }

    // Bounded, deterministic caller group ID (<= 28 chars) so any generated callerGroupId
    // can be passed straight back to `--caller`, even with 4096-char working directories.
    const callerGroupKey = (rm: any, c: PsAgentRow['caller']): string => {
      if (!c) return 'legacy'
      const locality = c.remote ? 'remote' : 'local'
      let prefix: 'conv' | 'sess' | 'meta'
      let parts: string[]
      if (c.conversationId) {
        prefix = 'conv'
        parts = [locality, c.client, c.conversationId, c.cwd ?? '']
      } else if (typeof rm?.session === 'string' && rm.session) {
        prefix = 'sess'
        parts = [locality, rm.session, c.cwd ?? '']
      } else {
        prefix = 'meta'
        const proc = c.via === 'mcp' ? (c.ppid ?? c.pid ?? '') : (c.pid ?? c.ppid ?? '')
        parts = [locality, c.via, c.client, String(proc), c.cwd ?? '']
      }
      return `${prefix}:${locality}:${hash(parts.join('\0')).slice(0, 16)}`
    }

    type ProjectedTaskRow = {
      id: string
      run: string
      name: string
      phase: string
      node_role: unknown
      node_access: unknown
      node_model: unknown
      node_goal: unknown
      t_spec_repo: unknown
      work_writer: unknown
      work_path: unknown
      work_origin: unknown
      work_origin_kind: unknown
      prev: unknown
      ref: unknown
      tries: unknown
      created_at: unknown
      reason: unknown
    }

    // Project only lightweight scalar columns in SQLite so 32KB specs/node goals are never
    // materialized or retained in scheduler worker memory.
    const RUN_SELECT_COLS = `
      r.id, r.epoch, r.created, r.paused, r.access,
      json_extract(rs.spec, '$.repo') AS spec_repo,
      json_extract(rs.spec, '$.key') AS spec_key,
      json_extract(rs.spec, '$.role') AS spec_role,
      json_extract(rs.spec, '$.workflow') AS spec_workflow,
      json_extract(rs.spec, '$.model') AS spec_model,
      substr(json_extract(rs.spec, '$.goal'), 1, 512) AS spec_goal,
      rc.req_key, rc.repo_path, rc.session, rc.via, rc.client, rc.client_version,
      rc.caller_cwd, rc.caller_pid, rc.caller_ppid,
      rc.conversation_id, rc.pane_id, rc.remote
    `
    const TASK_SELECT_COLS = `
      id, run, name, phase,
      json_extract(data, '$.node.role') AS node_role,
      json_extract(data, '$.node.access') AS node_access,
      json_extract(data, '$.node.model') AS node_model,
      substr(json_extract(data, '$.node.goal'), 1, 512) AS node_goal,
      json_extract(data, '$.spec.repo') AS t_spec_repo,
      json_extract(data, '$.work.writer') AS work_writer,
      json_extract(data, '$.work.path') AS work_path,
      json_extract(data, '$.work.origin') AS work_origin,
      json_extract(data, '$.work.originKind') AS work_origin_kind,
      json_extract(data, '$.prev') AS prev,
      json_extract(data, '$.ref') AS ref,
      json_extract(data, '$.tries') AS tries,
      json_extract(data, '$.createdAt') AS created_at,
      substr(json_extract(data, '$.reason'), 1, 512) AS reason
    `

    const strOrUndef = (v: unknown): string | undefined =>
      typeof v === 'string' && v.length > 0 ? v : undefined

    const matchesCallerFilter = (caller: PsAgentRow['caller'], groupId: string): boolean => {
      if (!callerFilter) return true
      const hay = [
        caller?.client ?? '',
        caller?.via ?? '',
        caller?.cwd ?? '',
        caller?.paneId ?? '',
        caller?.conversationId ?? '',
        caller?.session ?? '',
        groupId,
        caller?.pid ? String(caller.pid) : '',
        caller?.ppid ? String(caller.ppid) : '',
      ]
        .join(' ')
        .toLowerCase()
      return hay.includes(callerFilter)
    }

    const matchesRepoFilter = (repo: string, repoPath?: string, workspacePath?: string): boolean => {
      if (!repoFilter) return true
      return (
        repo.toLowerCase().includes(repoFilter) ||
        (repoPath ? repoPath.toLowerCase().includes(repoFilter) : false) ||
        (workspacePath ? workspacePath.toLowerCase().includes(repoFilter) : false)
      )
    }

    const resolveTaskRepo = (
      rm: any,
      tr: ProjectedTaskRow,
      legacyPath: string | undefined,
    ): { repoKey: string; repoPath?: string; workspacePath?: string } => {
      const repoKey = strOrUndef(rm?.spec_repo) ?? strOrUndef(tr.t_spec_repo) ?? '—'
      const workspacePath = strOrUndef(tr.work_path)
      let repoPath = strOrUndef(rm?.repo_path) ?? legacyPath
      if (!repoPath) repoPath = strOrUndef(tr.work_origin)
      if (!repoPath && tr.work_origin_kind === 'repo' && workspacePath) repoPath = workspacePath
      if (!repoPath) repoPath = cfg.repos[repoKey]?.path
      return { repoKey, repoPath, workspacePath }
    }

    const queryChunked = <T>(
      ids: string[],
      buildSql: (placeholders: string) => string,
    ): T[] => {
      const out: T[] = []
      const CHUNK = 200
      for (let i = 0; i < ids.length; i += CHUNK) {
        const slice = ids.slice(i, i + CHUNK)
        const placeholders = slice.map(() => '?').join(',')
        const rows = this.db.prepare(buildSql(placeholders)).all(...slice) as T[]
        out.push(...rows)
      }
      return out
    }

    const legacyRepoPathCache = new Map<string, string | undefined>()
    const ensureLegacyRepoPaths = (runIds: string[]) => {
      const missing = runIds.filter((rid) => !legacyRepoPathCache.has(rid))
      if (!missing.length) return
      for (const rid of missing) legacyRepoPathCache.set(rid, undefined)
      const rows = queryChunked<{ run: string; p: unknown }>(
        missing,
        (ph) =>
          `SELECT t.run AS run, json_extract(o.job, '$.repo.path') AS p
           FROM tasks t
           JOIN attempts a ON a.task = t.id
           JOIN dispatch_outbox o ON o.attempt_id = a.id
           WHERE t.run IN (${ph}) AND o.job IS NOT NULL
           ORDER BY t.run, a.n DESC`,
      )
      for (const r of rows) {
        const rid = String(r.run)
        const p = strOrUndef(r.p)
        if (p && !legacyRepoPathCache.get(rid)) legacyRepoPathCache.set(rid, p)
      }
    }

    // 1. Always load ALL active tasks independently via the partial index `tasks_active_by_run`
    //    (projected to lightweight scalar fields) so idle `ps` scans zero historical tasks.
    const activeTaskRows = this.rows(
      `SELECT ${TASK_SELECT_COLS} FROM tasks WHERE phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile')`,
    ) as ProjectedTaskRow[]
    const activeRunIds = [...new Set(activeTaskRows.map((r) => r.run))]

    const runMeta = new Map<string, any>()
    if (activeRunIds.length) {
      const rows = queryChunked<any>(
        activeRunIds,
        (ph) =>
          `SELECT ${RUN_SELECT_COLS}
           FROM runs r
           LEFT JOIN run_specs rs ON rs.run = r.id
           LEFT JOIN run_callers rc ON rc.run = r.id
           WHERE r.id IN (${ph})`,
      )
      for (const r of rows) runMeta.set(String(r.id), r)
    }

    // 2. When `--all` is requested, select up to `q.limit` COMPLETED runs using ONE exact SQL
    //    query (matching resolveTaskRepo + JS Unicode `.toLowerCase().includes()` semantics)
    //    so `--limit N` terminates immediately without batching delays or N+1 scans.
    const selectedCompletedRunIds: string[] = []
    if (q.all) {
      const matchingCfgRepoPathKeys = repoFilter
        ? Object.entries(cfg.repos)
            .filter(([, v]) => Boolean(v.path && v.path.toLowerCase().includes(repoFilter)))
            .map(([k]) => k)
        : []

      let completedSql = `
        SELECT ${RUN_SELECT_COLS}
        FROM runs r
        LEFT JOIN run_specs rs ON rs.run = r.id
        LEFT JOIN run_callers rc ON rc.run = r.id
        WHERE NOT EXISTS (
          SELECT 1 FROM tasks t
          WHERE t.run = r.id
            AND t.phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile')
        )`
      const completedParams: string[] = []
      if (repoFilter) {
        const taskRepoKeyExpr =
          "COALESCE(NULLIF(json_extract(rs.spec, '$.repo'), ''), NULLIF(json_extract(t.data, '$.spec.repo'), ''), '—')"
        let cfgFallbackExpr = '0'
        completedParams.push(repoFilter, repoFilter, repoFilter)
        if (matchingCfgRepoPathKeys.length) {
          const ph = matchingCfgRepoPathKeys.map(() => '?').join(',')
          completedParams.push(...matchingCfgRepoPathKeys)
          cfgFallbackExpr = `(${taskRepoKeyExpr} IN (${ph}))`
        }
        completedParams.push(repoFilter, repoFilter)
        // Evaluate legacy dispatch_outbox repo path AT MOST ONCE per run (outside the per-task
        // EXISTS loop) so large multi-task legacy runs remain O(tasks) instead of O(tasks^2).
        completedSql += `
        AND (
          EXISTS (
            SELECT 1 FROM tasks t
            WHERE t.run = r.id
              AND (
                omen_has(${taskRepoKeyExpr}, ?) = 1
                OR omen_has(NULLIF(rc.repo_path, ''), ?) = 1
                OR omen_has(json_extract(t.data, '$.work.path'), ?) = 1
              )
          )
          OR (
            NULLIF(rc.repo_path, '') IS NULL
            AND omen_path_or_fallback(
              (SELECT NULLIF(json_extract(o.job, '$.repo.path'), '')
               FROM tasks t2
               JOIN attempts a ON a.task = t2.id
               JOIN dispatch_outbox o ON o.attempt_id = a.id
               WHERE t2.run = r.id
                 AND o.job IS NOT NULL
                 AND NULLIF(json_extract(o.job, '$.repo.path'), '') IS NOT NULL
               ORDER BY a.n DESC
               LIMIT 1),
              EXISTS (
                SELECT 1 FROM tasks t
                WHERE t.run = r.id
                  AND omen_path_or_fallback(
                    COALESCE(
                      NULLIF(json_extract(t.data, '$.work.origin'), ''),
                      CASE WHEN json_extract(t.data, '$.work.originKind') = 'repo'
                           THEN NULLIF(json_extract(t.data, '$.work.path'), '') END
                    ),
                    ${cfgFallbackExpr},
                    ?
                  ) = 1
              ),
              ?
            ) = 1
          )
        )`
      }
      completedSql += ' ORDER BY r.created DESC, r.id DESC'

      const completedIter = this.db
        .prepare(completedSql)
        .iterate(...completedParams) as IterableIterator<any>
      try {
        for (const rm of completedIter) {
          const rid = String(rm.id)
          const caller = buildCaller(rm)
          const groupId = callerGroupKey(rm, caller)
          if (!matchesCallerFilter(caller, groupId)) continue
          runMeta.set(rid, rm)
          selectedCompletedRunIds.push(rid)
          if (selectedCompletedRunIds.length >= q.limit) break
        }
      } finally {
        completedIter.return?.()
      }
    }

    // 3. Load projected tasks ONLY for active runs (all sibling tasks when `--all`, or active
    //    tasks only when `!all`) plus the <= `q.limit` selected completed runs.
    const taskById = new Map<string, ProjectedTaskRow>()
    for (const r of activeTaskRows) taskById.set(r.id, r)
    if (q.all) {
      const fetchRunIds = [...new Set([...activeRunIds, ...selectedCompletedRunIds])]
      if (fetchRunIds.length) {
        const runTasks = queryChunked<ProjectedTaskRow>(
          fetchRunIds,
          (ph) => `SELECT ${TASK_SELECT_COLS} FROM tasks WHERE run IN (${ph})`,
        )
        for (const r of runTasks) taskById.set(r.id, r)
      }
    }

    // Compute global active summary BEFORE view filtering, then fetch attempt/event details
    // ONLY for the tasks that will actually be returned (avoiding unnecessary DB work).
    let runningAgents = 0,
      preparingAgents = 0,
      queuedAgents = 0
    const activeRunSet = new Set<string>()
    const activeCallerSet = new Set<string>()
    for (const tr of activeTaskRows) {
      activeRunSet.add(tr.run)
      const rm = runMeta.get(tr.run)
      activeCallerSet.add(callerGroupKey(rm, buildCaller(rm)))
      if (tr.phase === 'running' || tr.phase === 'cancelling') runningAgents++
      else if (tr.phase === 'preparing') preparingAgents++
      else queuedAgents++
    }

    // Batch-resolve legacy dispatch_outbox repo paths for any visible candidate runs missing rc.repo_path.
    const missingLegacyRuns = [
      ...new Set(
        [...taskById.values()]
          .map((tr) => tr.run)
          .filter((rid) => !strOrUndef(runMeta.get(rid)?.repo_path)),
      ),
    ]
    if (missingLegacyRuns.length) ensureLegacyRepoPaths(missingLegacyRuns)

    // Pre-filter visible tasks before querying attempts & events.
    const visibleRaw: {
      tr: ProjectedTaskRow
      rm: any
      repoKey: string
      repoPath?: string
      workspacePath?: string
      caller: PsAgentRow['caller']
      callerGroupId: string
    }[] = []

    for (const tr of taskById.values()) {
      const isAct = !isFinishedPhase(tr.phase)
      if (!q.all && !isAct) continue
      const rm = runMeta.get(tr.run)
      const caller = buildCaller(rm)
      const callerGroupId = callerGroupKey(rm, caller)
      if (!matchesCallerFilter(caller, callerGroupId)) continue

      const legacyPath = strOrUndef(rm?.repo_path) ? undefined : legacyRepoPathCache.get(tr.run)
      const { repoKey, repoPath, workspacePath } = resolveTaskRepo(rm, tr, legacyPath)
      if (!matchesRepoFilter(repoKey, repoPath, workspacePath)) continue
      visibleRaw.push({
        tr,
        rm,
        repoKey,
        repoPath,
        workspacePath,
        caller,
        callerGroupId,
      })
    }

    // 4. Query attempts & covered event timings ONLY for the final visible tasks!
    const visibleTaskIds = visibleRaw.map((v) => v.tr.id)
    const openAttemptByTask = new Map<string, { id: string; endpoint?: string; host?: string }>()
    const latestAttemptByTask = new Map<string, { id: string; endpoint?: string; host?: string }>()
    const timingByTask = new Map<string, { startedAt?: number; endedAt?: number }>()
    if (visibleTaskIds.length) {
      const attRows = queryChunked<any>(
        visibleTaskIds,
        (ph) =>
          `SELECT a.id, a.task, a.n, a.endpoint, a.closed, ha.host
           FROM attempts a
           LEFT JOIN host_attempts ha ON ha.attempt = a.id
           WHERE a.task IN (${ph})
           ORDER BY a.task, a.closed ASC, a.n DESC`,
      )
      for (const a of attRows) {
        const tid = String(a.task)
        const entry = {
          id: String(a.id),
          endpoint: typeof a.endpoint === 'string' && a.endpoint ? a.endpoint : undefined,
          host: typeof a.host === 'string' && a.host ? String(a.host) : undefined,
        }
        if (Number(a.closed) === 0 && !openAttemptByTask.has(tid)) {
          openAttemptByTask.set(tid, entry)
        }
        if (!latestAttemptByTask.has(tid)) {
          latestAttemptByTask.set(tid, entry)
        }
      }
      const evtRows = queryChunked<any>(
        visibleTaskIds,
        (ph) =>
          `SELECT task,
                  MIN(CASE WHEN kind IN ('preparing','running') THEN at END) AS started_at,
                  MAX(CASE WHEN kind IN ('succeeded','accepted','failed','cancelled','blocked','reconcile') THEN at END) AS ended_at
           FROM events
           WHERE task IN (${ph})
             AND kind IN ('preparing','running','succeeded','accepted','failed','cancelled','blocked','reconcile')
           GROUP BY task`,
      )
      for (const ev of evtRows) {
        timingByTask.set(String(ev.task), {
          startedAt: typeof ev.started_at === 'number' ? ev.started_at : undefined,
          endedAt: typeof ev.ended_at === 'number' ? ev.ended_at : undefined,
        })
      }
    }

    const agents: PsAgentRow[] = visibleRaw.map(
      ({ tr, rm, repoKey, repoPath, workspacePath, caller, callerGroupId }) => {
        const isAct = !isFinishedPhase(tr.phase)
        const isQueuedLike = tr.phase === 'queued' || tr.phase === 'waiting'
        // For queued/waiting retries without an open attempt, never display a closed/retired host
        // or previous attempt as the current assignment!
        const liveAtt = openAttemptByTask.get(tr.id)
        const chosenAtt = isQueuedLike
          ? liveAtt
          : isAct
            ? (liveAtt ?? latestAttemptByTask.get(tr.id))
            : latestAttemptByTask.get(tr.id)
        const source = isQueuedLike
          ? liveAtt?.endpoint
          : (chosenAtt?.endpoint ?? strOrUndef(tr.prev))
        const attemptId = isQueuedLike
          ? liveAtt?.id
          : (chosenAtt?.id ?? strOrUndef(tr.ref))
        const hostId = chosenAtt?.host
        const timing = timingByTask.get(tr.id)
        const createdAt = Number(tr.created_at ?? rm?.created ?? now)
        const startedAt = timing?.startedAt
        const endedAt = isAct ? undefined : timing?.endedAt
        const baseStart = startedAt ?? createdAt
        const elapsedMs = isAct
          ? Math.max(0, now - baseStart)
          : Math.max(0, (endedAt ?? createdAt) - baseStart)
        const reqKey = strOrUndef(rm?.req_key) ?? strOrUndef(rm?.spec_key)
        const requestedModel = strOrUndef(tr.node_model) ?? strOrUndef(rm?.spec_model)
        const goalSummary =
          sanitizeText(tr.node_goal, 240) ?? sanitizeText(rm?.spec_goal, 240) ?? ''
        const reasonSummary = sanitizeText(tr.reason, 240)
        return {
          run: tr.run,
          ...(reqKey ? { reqKey } : {}),
          epoch: Number(rm?.epoch ?? 1),
          paused: Boolean(rm?.paused),
          task: tr.id,
          name: tr.name,
          role: strOrUndef(tr.node_role) ?? strOrUndef(rm?.spec_role) ?? '—',
          workflow: strOrUndef(rm?.spec_workflow) ?? 'single',
          phase: tr.phase,
          active: isAct,
          access: tr.node_access === 'rw' || Boolean(tr.work_writer) ? 'rw' : 'ro',
          ...(source ? { source } : {}),
          ...(requestedModel ? { requestedModel } : {}),
          repo: repoKey,
          ...(repoPath ? { repoPath } : {}),
          ...(workspacePath ? { workspacePath } : {}),
          ...(attemptId ? { attempt: attemptId } : {}),
          ...(hostId ? { hostId } : {}),
          tries: Number(tr.tries ?? 0),
          createdAt,
          ...(startedAt !== undefined ? { startedAt } : {}),
          ...(endedAt !== undefined ? { endedAt } : {}),
          elapsedMs,
          goal: goalSummary,
          ...(reasonSummary ? { reason: reasonSummary } : {}),
          callerGroupId,
          ...(caller ? { caller } : {}),
        }
      },
    )

    agents.sort((a, b) => {
      const ra = phaseRank(a.phase)
      const rb = phaseRank(b.phase)
      if (ra !== rb) return ra - rb
      return b.createdAt - a.createdAt || a.task.localeCompare(b.task)
    })

    const applyCallerGroupMeta = (grp: PsCallerGroup, c: NonNullable<PsAgentRow['caller']>) => {
      grp.via = c.via
      grp.client = c.client
      if (c.clientVersion) grp.clientVersion = c.clientVersion
      else delete grp.clientVersion
      if (c.cwd) grp.cwd = c.cwd
      else delete grp.cwd
      if (c.pid) grp.pid = c.pid
      else delete grp.pid
      if (c.ppid) grp.ppid = c.ppid
      else delete grp.ppid
      if (c.conversationId) grp.conversationId = c.conversationId
      else delete grp.conversationId
      if (c.paneId) grp.paneId = c.paneId
      else delete grp.paneId
      grp.remote = c.remote
      grp.connected = c.connected
    }

    const callerMap = new Map<string, PsCallerGroup>()
    for (const row of agents) {
      let grp = callerMap.get(row.callerGroupId)
      if (!grp) {
        const c = row.caller
        grp = {
          id: row.callerGroupId,
          via: c?.via ?? 'unknown',
          client: c?.client ?? 'legacy/unknown',
          ...(c?.clientVersion ? { clientVersion: c.clientVersion } : {}),
          ...(c?.cwd ? { cwd: c.cwd } : {}),
          ...(c?.pid ? { pid: c.pid } : {}),
          ...(c?.ppid ? { ppid: c.ppid } : {}),
          ...(c?.conversationId ? { conversationId: c.conversationId } : {}),
          ...(c?.paneId ? { paneId: c.paneId } : {}),
          remote: Boolean(c?.remote),
          connected: Boolean(c?.connected),
          active: 0,
          running: 0,
          preparing: 0,
          queued: 0,
          total: 0,
          repos: [],
        }
        callerMap.set(row.callerGroupId, grp)
      } else if (!grp.connected && row.caller?.connected) {
        // Prefer a live connected member's PID/PPID/pane metadata so we never display
        // a green connected dot beside a disconnected process's PID.
        applyCallerGroupMeta(grp, row.caller)
      }
      grp.total++
      if (row.active) {
        grp.active++
        if (row.phase === 'running' || row.phase === 'cancelling') {
          grp.running++
        } else if (row.phase === 'preparing') {
          grp.preparing++
        } else {
          grp.queued++
        }
      }
      if (row.repo && !grp.repos.includes(row.repo)) grp.repos.push(row.repo)
    }
    const callers = [...callerMap.values()].sort(
      (a, b) => b.active - a.active || Number(b.connected) - Number(a.connected) || b.total - a.total,
    )

    return {
      now,
      all: q.all,
      filtered,
      summary: {
        activeAgents: activeTaskRows.length,
        runningAgents,
        preparingAgents,
        queuedAgents,
        activeRuns: activeRunSet.size,
        activeHosts,
        idleHosts,
        reservedMiB,
        activeCallerSessions: activeCallerSet.size,
        shownAgents: agents.length,
      },
      callers,
      agents,
      hosts,
    }
  }
}
