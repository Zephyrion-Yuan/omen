import { existsSync, lstatSync, readFileSync } from 'node:fs'
import { join, sep } from 'node:path'
import { layout } from '../pool.js'
import { initialWindow, feedback, type Window } from '../provider-window.js'
import { routingFingerprint, securityFingerprint } from '../fingerprints.js'
import type { Admission } from '../admission.js'
import { estimate } from '../resources.js'
import { DatabaseSync, type StatementSync } from 'node:sqlite'
import { sanitizeText } from '../caller.js'
import { id, check, stable, hash, dir, state } from '../paths.js'
import type {
  CallerMeta,
  Config,
  Control,
  Job,
  NodeSpec,
  Outcome,
  PersistedCaller,
  PsAgentRow,
  PsCallerGroup,
  PsHostRow,
  PsQuery,
  PsSnapshot,
  Query,
  RepoFacts,
  Submit,
  WorkspaceLease,
} from '../types.js'
import {
  compile,
  children,
  reviewNode,
  reviewId,
  reviewAnswer,
  parseDecision,
} from '../workflow.js'
import { charge, quotaUsable } from '../accounting.js'
import { generation } from '../profiles.js'
import { quotaKey, accountKey } from '../quota.js'
import type { Endpoint, Repo, Quota } from '../types.js'
import { requireGrant, resolvedRepoSources } from '../project.js'
import { Router } from '../registry.js'
import {
  casMetaFromStat,
  casMetaMatches,
  gitState,
  inferReaderOriginKind,
  normalizeReaderLease,
  overlap,
  preVerifyExistingCasObject,
  repairCasObjectFromWorkspace,
  resources,
  type CasFileMeta,
} from '../work.js'
import { safeRestoreQuarantinedWorkspace, type GcReclaimRow } from '../gc-restore.js'
import { clip, fill } from '../tokens.js'

export type Task = {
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
  usage?: Record<string, number>
  input?: string
  parent?: string
}
const finished = ['succeeded', 'failed', 'cancelled', 'accepted', 'blocked', 'reconcile']
const good = (t: Task) => ['accepted', 'succeeded'].includes(t.phase)
const active = (t: Task) => ['preparing', 'running', 'cancelling'].includes(t.phase)
const today = () => new Date().toISOString().slice(0, 10)
class Busy extends Error {}
// P1-03 & B4: Backfill missing `originKind` on legacy Schema v14 Reader workspaces using the
// same inference rules as `inspect()` / `inferReaderOriginKind()`.
function normalizeLegacyReaderWorkspace(w: any, repoPath?: string): boolean {
  if (!w || typeof w !== 'object' || w.kind !== 'reader' || w.originKind) return false
  if (typeof w.path !== 'string' || !w.path) return false
  if (repoPath) {
    w.originKind = inferReaderOriginKind(repoPath, w.path)
  } else if (w.path.startsWith(join(state, 'copies') + sep)) {
    w.originKind = 'copy'
  } else if (w.path.startsWith(join(state, 'worktrees') + sep) && gitState(w.path) === 'VALID') {
    w.originKind = 'git'
  } else {
    w.originKind = 'repo'
  }
  return true
}
export class Store {
  db: DatabaseSync
  private statements = new Map<string, StatementSync>()
  private statement(sql: string) {
    let q = this.statements.get(sql)
    if (!q) {
      q = this.db.prepare(sql)
      this.statements.set(sql, q)
    }
    return q
  }
  constructor(path: string) {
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
        "CREATE INDEX IF NOT EXISTS events_timing_by_task ON events(task,kind,at) WHERE kind IN ('preparing','running','succeeded','accepted','failed','cancelled','blocked','reconcile')",
        "CREATE INDEX IF NOT EXISTS events_applied_by_task ON events(task) WHERE kind='applied'",
        'CREATE TABLE IF NOT EXISTS requests(k TEXT PRIMARY KEY,digest TEXT,response TEXT,status TEXT NOT NULL DEFAULT \'completed\')',
        'CREATE TABLE IF NOT EXISTS attempts(id TEXT PRIMARY KEY,task TEXT,n INTEGER,endpoint TEXT,epoch INTEGER,closed INTEGER DEFAULT 0,outcome TEXT,UNIQUE(task,n))',
        'CREATE UNIQUE INDEX IF NOT EXISTS one_live ON attempts(task) WHERE closed=0',
        'CREATE TABLE IF NOT EXISTS dispatch_outbox(attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),job TEXT,state TEXT,created INTEGER)',
        'CREATE TABLE IF NOT EXISTS hosts(id TEXT PRIMARY KEY,domain TEXT,state TEXT,width INTEGER,base INTEGER,extra INTEGER,writer INTEGER,created INTEGER,cursor INTEGER DEFAULT 0,group_id TEXT)',
        "CREATE INDEX IF NOT EXISTS live_hosts ON hosts(domain,state) WHERE state!='dead'",
        'CREATE TABLE IF NOT EXISTS host_attempts(attempt TEXT PRIMARY KEY REFERENCES attempts(id),host TEXT REFERENCES hosts(id),closed INTEGER DEFAULT 0,seq INTEGER DEFAULT 0,session TEXT,turn TEXT)',
        'CREATE INDEX IF NOT EXISTS open_lanes ON host_attempts(host,closed)',
        'CREATE TRIGGER IF NOT EXISTS release_lane AFTER UPDATE OF closed ON attempts WHEN NEW.closed=1 BEGIN UPDATE host_attempts SET closed=1 WHERE attempt=NEW.id; END',
        'CREATE TABLE IF NOT EXISTS leases(k TEXT PRIMARY KEY,holder TEXT,bucket TEXT)',
        'CREATE INDEX IF NOT EXISTS leases_by_holder ON leases(holder)',
        'CREATE TABLE IF NOT EXISTS slot_counts(bucket TEXT PRIMARY KEY,used INTEGER NOT NULL CHECK(used>=0))',
        'CREATE TABLE IF NOT EXISTS run_specs(run TEXT PRIMARY KEY REFERENCES runs(id),spec TEXT NOT NULL)',
        'CREATE TABLE IF NOT EXISTS run_callers(run TEXT PRIMARY KEY REFERENCES runs(id),req_key TEXT,repo_path TEXT,session TEXT,via TEXT,client TEXT,client_version TEXT,caller_cwd TEXT,caller_pid INTEGER,caller_ppid INTEGER,conversation_id TEXT,pane_id TEXT,remote INTEGER DEFAULT 0,created INTEGER)',
        'CREATE INDEX IF NOT EXISTS run_callers_by_session ON run_callers(session)',
        'CREATE TABLE IF NOT EXISTS provider_windows(k TEXT PRIMARY KEY,width INTEGER,successes INTEGER,until_ms INTEGER,epoch INTEGER,probing INTEGER)',
        'CREATE TABLE IF NOT EXISTS funds(k TEXT PRIMARY KEY,spent INTEGER DEFAULT 0,held INTEGER DEFAULT 0,CHECK(held>=0 AND spent>=0))',
        'CREATE TABLE IF NOT EXISTS reserved(attempt TEXT,k TEXT,amount INTEGER,PRIMARY KEY(attempt,k))',
        'CREATE TABLE IF NOT EXISTS auth_exclusions(task TEXT, account TEXT, generation TEXT, PRIMARY KEY(task,account))',
        'CREATE TABLE IF NOT EXISTS auth_versions(account TEXT PRIMARY KEY, generation TEXT, epoch INTEGER DEFAULT 0)',
        'CREATE TABLE IF NOT EXISTS health(k TEXT PRIMARY KEY,until_ms INTEGER,fault TEXT)',
        'CREATE TABLE IF NOT EXISTS evidence(k TEXT PRIMARY KEY,ref TEXT,at INTEGER)',
        'CREATE INDEX IF NOT EXISTS by_source ON attempts(endpoint,closed)',
        'CREATE TABLE IF NOT EXISTS quotas(k TEXT PRIMARY KEY,data TEXT NOT NULL)',
        'CREATE TABLE IF NOT EXISTS charges(attempt TEXT PRIMARY KEY,source TEXT,method TEXT,amount INTEGER,reserve INTEGER,usage TEXT,at INTEGER)',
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
    this.tx(() => {
      if (schema === 1) {
        this.db.exec(`ALTER TABLE leases ADD COLUMN bucket TEXT;
          INSERT OR IGNORE INTO run_specs SELECT run,json_remove(json_extract(data,'$.spec'),'$.nodes') FROM tasks;
          UPDATE tasks SET data=json_remove(data,'$.spec')`)
        for (const { k } of this.rows(
          "SELECT k FROM leases WHERE k GLOB 'slot:*' OR k GLOB 'endpoint:*' OR k GLOB 'session:*' OR k GLOB 'probe:*'",
        ))
          this.exec('UPDATE leases SET bucket=? WHERE k=?', k.slice(0, k.lastIndexOf(':') + 1), k)
      }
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
        // P1-03 & B4: Backfill `originKind` on historical v14 Reader workspaces in `tasks` and `dispatch_outbox`!
        for (const tr of this.rows('SELECT id, data FROM tasks')) {
          let td: any
          try {
            td = JSON.parse(tr.data)
          } catch {
            continue
          }
          if (normalizeLegacyReaderWorkspace(td?.work)) {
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
          if (normalizeLegacyReaderWorkspace(jb?.workspace, jb?.repo?.path)) {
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
          const allProvenUnstarted =
            openAttempts.length > 0 &&
            openAttempts.every((oa) => this.isAttemptProvenUnstarted(oa.id, oa.outbox_state, oa.job))
          const isCompatible = this.isResumeEligibleTask(taskObj)
          if (!isCompatible) {
            const reason = 'RESUME_INCOMPATIBLE: resume requires single read-only workflow'
            if (openAttempts.length > 0) {
              if (allProvenUnstarted) {
                this.blockUnstartedAttemptsInTx(
                  taskObj,
                  openAttempts.map((oa) => oa.id),
                  reason,
                )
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
                this.blockUnstartedAttemptsInTx(
                  taskObj,
                  openAttempts.map((oa) => oa.id),
                  resolved.reason,
                )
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
      this.repairOpenUnstartedAttemptsInTx()
      const casPendingCols = new Set(
        this.rows('PRAGMA table_info(cas_pending)').map((r: any) => String(r.name)),
      )
      if (!casPendingCols.has('claim_path')) {
        this.db.exec('ALTER TABLE cas_pending ADD COLUMN claim_path TEXT')
      }
      this.db
        .exec(`CREATE INDEX IF NOT EXISTS gc_reclaims_by_batch ON gc_reclaims(batch_id);
        CREATE INDEX IF NOT EXISTS cas_pending_by_claim ON cas_pending(claim_path) WHERE claim_path IS NOT NULL;
        CREATE TRIGGER IF NOT EXISTS release_slot AFTER DELETE ON leases WHEN OLD.bucket IS NOT NULL
        BEGIN UPDATE slot_counts SET used=used-1 WHERE bucket=OLD.bucket; END;
        DELETE FROM slot_counts;
        INSERT INTO slot_counts SELECT bucket,count(*) FROM leases WHERE bucket IS NOT NULL GROUP BY bucket;
        PRAGMA user_version=17`)
      const rcCols = new Set(
        this.rows('PRAGMA table_info(run_callers)').map((r: any) => String(r.name)),
      )
      if (!rcCols.has('repo_path')) this.db.exec('ALTER TABLE run_callers ADD COLUMN repo_path TEXT')
    })
  }
  private isAttemptProvenUnstarted(
    attemptId: string,
    outboxState: string | null,
    jobJson?: string | null,
  ): boolean {
    if (outboxState === 'preparing') return true
    if (outboxState !== 'pending') return false
    const folder = dir(attemptId)
    if (
      existsSync(join(folder, 'claimed')) ||
      existsSync(join(folder, 'result')) ||
      existsSync(join(folder, 'cgroup'))
    ) {
      return false
    }
    if (!existsSync(join(folder, 'job'))) return true
    // Crash window after writing `job` before host launched/claimed:
    // proven unstarted if the assigned host NEVER launched (no `group_id` AND no `owner` file)
    // or is already marked `dead` while `claimed`/`result`/`cgroup` were never created!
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
    const hasOwner = existsSync(join(dir(hostId), 'owner'))
    if (!h) return !hasOwner
    if (h.state === 'dead') return true
    return !h.group_id && !hasOwner
  }
  private closeAndRefundUnstartedAttemptInTx(
    attemptId: string,
    outcome: string,
    reason: string,
    now: number,
  ) {
    const upd = this.exec(
      'UPDATE attempts SET closed=1,outcome=? WHERE id=? AND closed=0',
      outcome,
      attemptId,
    )
    this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", attemptId)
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
    this.exec('DELETE FROM leases WHERE holder=?', attemptId)
  }
  private blockUnstartedAttemptsInTx(
    taskObj: Task,
    attemptIds: string[],
    reason: string,
    emitBlockedEvent = true,
  ) {
    const now = Date.now()
    const isCancelling = taskObj.phase === 'cancelling'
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
    let prevSource: string | undefined
    let floor = 0
    let switches = 0
    let upgrades = 0
    let firstReserve: number | undefined
    let lastRef: string | undefined
    let validTries = 0
    for (const hr of histRows) {
      if (discarded.has(hr.id) || hr.outcome === 'resume_binding_mismatch') continue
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
        hr.outcome === 'prepare' ||
        hr.outcome === 'environment_changed'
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
      lastRef = hr.id
      if (hr.outcome !== 'environment_changed') validTries++
    }
    taskObj.prev = prevSource
    taskObj.floor = floor
    taskObj.switches = switches
    taskObj.upgrades = upgrades
    taskObj.firstReserve = firstReserve
    taskObj.ref = lastRef
    taskObj.tries = validTries
  }
  private requeueUnstartedAttemptsInTx(taskObj: Task, attemptIds: string[], reason: string) {
    const now = Date.now()
    // Round 22 P1-01: Cancellation ALWAYS takes precedence over mismatch requeue — NEVER
    // resurrect a `cancelling` task back to `queued`!
    if (taskObj.phase === 'cancelling') {
      for (const attemptId of attemptIds) {
        this.closeAndRefundUnstartedAttemptInTx(attemptId, 'cancelled', 'Cancelled', now)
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
      this.closeAndRefundUnstartedAttemptInTx(attemptId, 'resume_binding_mismatch', reason, now)
    }
    this.exec('DELETE FROM leases WHERE holder=?', taskObj.id)
    // Round 22 & 23 P2-01: Restore routing state (`prev`, `floor`, `switches`, `upgrades`, `firstReserve`,
    // `ref`, `tries`) from valid preceding attempt history while preserving monotonic `attemptSeq` & `epoch`!
    this.restoreRoutingStateFromHistoryInTx(taskObj, attemptIds)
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
  }
  private repairOpenUnstartedAttemptsInTx() {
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
      if (!this.isAttemptProvenUnstarted(oa.id, oa.outbox_state, oa.job)) continue
      const tRow = this.row('SELECT data FROM tasks WHERE id=?', oa.task)
      if (!tRow) continue
      let t: Task
      try {
        t = this.decode(tRow)
      } catch {
        continue
      }
      if (t.phase === 'blocked') {
        this.blockUnstartedAttemptsInTx(
          t,
          [oa.id],
          t.reason ?? 'Closed stranded unstarted attempt on blocked task',
          false,
        )
        continue
      }
      if (!t.spec.resume) continue
      let job: Job | undefined
      if (oa.job) {
        try {
          job = JSON.parse(oa.job)
        } catch {}
      }
      if (!job) continue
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
      const verdict = this.inspectOutstandingResumeJob(t, job)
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
    return (
      existsSync(join(dir(t.resumeFrom), 'native-session')) &&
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
  isJobProvenUnstarted(j: Job, outboxState?: string | null): boolean {
    const st =
      outboxState ??
      (
        this.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', j.attempt) as
          | { state: string }
          | undefined
      )?.state ??
      null
    return this.isAttemptProvenUnstarted(j.attempt, st, JSON.stringify(j))
  }
  blockIncompatibleAttempt(j: Job, reason: string): boolean {
    return this.tx(() => {
      const t = this.task(j.task)
      if (!active(t) && t.phase !== 'blocked') return false
      const outbox = this.row(
        'SELECT state, job FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string; job: string | null } | undefined
      if (!outbox || !this.isAttemptProvenUnstarted(j.attempt, outbox.state, outbox.job)) {
        return false
      }
      this.blockUnstartedAttemptsInTx(t, [j.attempt], reason, t.phase !== 'blocked')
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
            ...(prior.usage ? { resumeUsage: prior.usage } : {}),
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
  private decode(row: any): Task {
    const t = JSON.parse(row.data)
    t.spec = JSON.parse(this.row('SELECT spec FROM run_specs WHERE run=?', t.run).spec)
    normalizeLegacyReaderWorkspace(t.work)
    return t
  }
  tx<T>(f: () => T) {
    this.db.exec('BEGIN IMMEDIATE')
    try {
      const result = f()
      this.db.exec('COMMIT')
      return result
    } catch (e) {
      this.db.exec('ROLLBACK')
      throw e
    }
  }
  row(sql: string, ...args: (number | string | null)[]): any {
    return this.statement(sql).get(...args)
  }
  rows(sql: string, ...args: (number | string | null)[]): any[] {
    return this.statement(sql).all(...args)
  }
  exec(sql: string, ...args: (number | string | null)[]) {
    return this.statement(sql).run(...args)
  }
  event(t: Task, kind = t.phase, detail = '') {
    this.exec(
      'INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)',
      t.run,
      t.id,
      kind,
      detail,
      Date.now(),
    )
  }
  persist(t: Task, phase = t.phase, reason?: string) {
    t.phase = phase
    t.reason = reason
    this.exec(
      'INSERT INTO tasks VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET phase=excluded.phase,data=excluded.data',
      t.id,
      t.run,
      t.node.id,
      phase,
      JSON.stringify({ ...t, spec: undefined }),
    )
    this.event(t, phase, reason)
  }
  setAttemptResumable(attempt: string, resumable: boolean) {
    const row = this.row('SELECT task FROM attempts WHERE id=?', attempt)
    if (!row) return
    const taskRow = this.row('SELECT data FROM tasks WHERE id=?', row.task)
    if (!taskRow) return
    const t: Task = JSON.parse(taskRow.data)
    if (t.ref !== attempt) return
    t.resumable = resumable
    t.archiveState = resumable ? 'ready' : 'failed'
    this.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t), row.task)
  }
  failPendingArchives(hostId: string) {
    const rows = this.rows('SELECT attempt FROM host_attempts WHERE host=?', hostId)
    for (const r of rows) {
      const attemptRow = this.row('SELECT task FROM attempts WHERE id=?', r.attempt)
      if (!attemptRow) continue
      const taskRow = this.row('SELECT data FROM tasks WHERE id=?', attemptRow.task)
      if (!taskRow) continue
      const t: Task = JSON.parse(taskRow.data)
      if (t.ref !== r.attempt || t.archiveState !== 'pending') continue
      const ready = existsSync(join(dir(r.attempt), 'native-session'))
      t.resumable = ready
      t.archiveState = ready ? 'ready' : 'failed'
      this.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t), attemptRow.task)
    }
  }
  activeWorkspaceReclaim(taskId: string): GcReclaimRow | undefined {
    return this.row(
      "SELECT * FROM gc_reclaims WHERE task=? AND state IN ('planned','quarantined','verified','deleting','deleted','restore_conflict','reconcile') ORDER BY created DESC LIMIT 1",
      taskId,
    ) as GcReclaimRow | undefined
  }
  markWorkspaceReleased(taskId: string) {
    this.tx(() => {
      const row = this.row('SELECT data FROM tasks WHERE id=?', taskId)
      if (!row) return
      const t: Task = JSON.parse(row.data)
      t.workspaceReleasedAt = Date.now()
      delete t.work
      delete t.expected
      delete t.verifiedDigest
      delete t.changes
      this.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t), taskId)
      this.exec('DELETE FROM leases WHERE holder=?', taskId)
    })
  }
  markAttemptArtifactsCleanedInTx(attemptId: string) {
    const row = this.row('SELECT task FROM attempts WHERE id=?', attemptId)
    if (!row) return
    const taskRow = this.row('SELECT data FROM tasks WHERE id=?', row.task)
    if (!taskRow) return
    const t: Task = JSON.parse(taskRow.data)
    if (t.ref !== attemptId) return
    if (t.resumable || t.archiveState === 'ready' || t.archiveState === 'pending') {
      t.resumable = false
      t.archiveState = 'failed'
      this.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t), row.task)
    }
  }
  markAttemptArtifactsCleaned(attemptId: string) {
    this.tx(() => {
      this.markAttemptArtifactsCleanedInTx(attemptId)
    })
  }
  hasOpenCapacity(t: Task, router: Router, keys: string[]): boolean {
    const cfg = router.cfg
    const repo = cfg.repos[t.spec.repo]
    if (!repo) return true
    const now = Date.now()
    for (const key of keys) {
      const e = cfg.sources[key]
      if (!e) continue
      const epUsed =
        this.row('SELECT used FROM slot_counts WHERE bucket=?', 'endpoint:' + key + ':')?.used ?? 0
      if (epUsed >= e.limit) continue
      if (repo.network) {
        const acc = accountKey(repo, e)
        const accWin = this.window(acc, cfg)
        const srcWin = this.window(acc + '/' + key, cfg)
        if (accWin.until_ms > now || srcWin.until_ms > now) continue
        const accUsed =
          this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + acc + ':')?.used ?? 0
        const srcUsed =
          this.row('SELECT used FROM slot_counts WHERE bucket=?', 'window:' + acc + '/' + key + ':')
            ?.used ?? 0
        if (accUsed >= (accWin.probing ? 1 : accWin.width)) continue
        if (srcUsed >= (srcWin.probing ? 1 : srcWin.width)) continue
      }
      return true
    }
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
    return this.rows('SELECT data FROM tasks WHERE run=? ORDER BY rowid', run).map((row) =>
      this.decode(row),
    )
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
    // P1-01: Zero bypass for real Git Writers entering `succeeded` — require 64-hex SHA-256 digest
    // AND both `checkpoint` and `changes` artifacts matching lease, digest, filesDigest, and entries!
    if (strictRequired) {
      if (typeof result.checkpoint !== 'string' || !/^[0-9a-f]{64}$/.test(result.checkpoint)) {
        return {
          ok: false,
          reason: 'CAS_INTEGRITY_FAILED: invalid checkpoint digest format',
          proofs,
        }
      }
      if (!existsSync(ckptFile) || !existsSync(changesFile)) {
        return {
          ok: false,
          reason: 'CAS_INTEGRITY_FAILED: missing checkpoint or changes artifact',
          proofs,
        }
      }
    } else if (!existsSync(changesFile)) {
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
    this.persist(t)
    return t
  }
  submit(spec: Submit, router: Router, caller?: PersistedCaller) {
    return this.tx(() =>
      this.once('run:' + spec.key, spec, () => {
        const repo = requireGrant(router.cfg, spec.repo, spec.access)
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
        const nodes = compile(spec, router.cfg.maxNodes)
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
            ...(prior.usage ? { resumeUsage: prior.usage } : {}),
          }
        }
        const tasks = nodes.map((n) => {
          const model = n.model ?? spec.model
          check(
            router.candidates(spec, n.role, 0, 0, undefined, model).length,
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
        return { run, epoch: 1, task: tasks[0].id, state: 'queued', seq: this.last(run) }
      }),
    )
  }
  last(run: string): number {
    return this.row('SELECT max(seq) AS seq FROM events WHERE run=?', run)?.seq || 0
  }
  pending() {
    const rows = this.rows(
      "SELECT t.data FROM tasks t JOIN runs r ON t.run=r.id WHERE t.phase IN ('queued','waiting') AND r.paused=0 ORDER BY t.rowid",
    )
    const ready: Task[] = []
    const dependencies = new Map<string, Task[]>()
    for (const row of rows) {
      const t = this.decode(row)
      if (!t.node.deps.length) {
        ready.push(t)
        continue
      }
      const siblings = dependencies.get(t.run) ?? this.all(t.run)
      dependencies.set(t.run, siblings)
      const deps = siblings.filter((d) => t.node.deps.includes(d.node.id))
      if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
        if (deps.length === t.node.deps.length && deps.every((d) => finished.includes(d.phase))) {
          if (
            deps.some(
              (d) =>
                !good(d) &&
                !(d.phase === 'failed' && d.reason === 'task') &&
                d.reason !== 'Dependency failed',
            )
          )
            this.persist(t, 'blocked', 'Worker needs operator review')
          else ready.push(t)
        }
        continue
      }
      if (deps.some((d) => finished.includes(d.phase) && !good(d))) {
        this.persist(t, 'blocked', 'Dependency failed')
        continue
      }
      if (deps.every(good)) ready.push(t)
    }
    const queues = new Map<string, Task[]>()
    for (const task of ready) {
      const run = queues.get(task.run) ?? []
      run.push(task)
      queues.set(task.run, run)
    }
    const ordered: Task[] = []
    while (queues.size)
      for (const [key, q] of queues) {
        ordered.push(q.shift()!)
        if (!q.length) queues.delete(key)
      }
    return ordered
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
  reauthorized(repo: Repo, ep: Endpoint) {
    const account = accountKey(repo, ep)
    this.exec(
      'INSERT INTO auth_versions VALUES(?,?,1) ON CONFLICT(account) DO UPDATE SET generation=excluded.generation,epoch=epoch+1',
      account,
      generation(repo, ep),
    )
    this.exec('DELETE FROM auth_exclusions WHERE account=?', account)
    this.exec("UPDATE health SET until_ms=0 WHERE k=? AND fault='auth'", account)
    this.exec('DELETE FROM quotas WHERE k=?', quotaKey(repo, ep))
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
      for (const b of this.rows("SELECT k FROM reserved WHERE attempt=? AND k LIKE 'usd:%'", ref)) {
        this.exec('UPDATE funds SET spent=spent+? WHERE k=?', amount - row.amount, b.k)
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
    for (const row of this.rows('SELECT * FROM reserved WHERE attempt=?', job.attempt)) {
      this.exec(
        'UPDATE funds SET held=held-?,spent=spent+? WHERE k=?',
        row.amount,
        row.k.startsWith('usd:') ? bill.amount : row.amount,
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
    )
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
      if (!this.isResumeEligibleTask(t)) return { keys: [], original: 0 }
      let resumeRef = t.resumeFrom
      let resumeSource = t.resumeSource
      if (!resumeRef || !resumeSource) {
        const resolved = this.resolveLegacyResumeSnapshotInTx(t)
        if (!resolved.ok) return { keys: [], original: 0 }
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
    const original = keys.length
    keys = keys.filter((k) => {
      const repo = router.cfg.repos[t.spec.repo],
        ep = router.cfg.sources[k],
        account = accountKey(repo, ep)
      if (
        repo.network &&
        [account, account + '/' + k].some((id) => this.window(id, router.cfg).until_ms > Date.now())
      )
        return false
      const previous = this.row('SELECT generation FROM auth_versions WHERE account=?', account)
      if (!previous) return true
      const current = generation(repo, ep)
      if (previous.generation !== current) {
        this.reauthorized(repo, ep)
        blacklist.delete(account)
        return true
      }
      return !this.row(
        'SELECT 1 FROM auth_exclusions WHERE task=? AND account=? AND generation=?',
        t.id,
        account,
        current,
      )
    })
    keys = keys.filter(
      (k) =>
        ![
          ...router.cfg.sources[k].groups.map((g) => 'g:' + g),
          'e:' + k,
          accountKey(router.cfg.repos[t.spec.repo], router.cfg.sources[k]),
        ].some((k) => blacklist.has(k)),
    )
    const repo = router.cfg.repos[t.spec.repo]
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
    return { keys, original }
  }
  window(key: string, cfg: Config): Window {
    return (
      this.row('SELECT * FROM provider_windows WHERE k=?', key) ??
      initialWindow(cfg.admission.initialWindow)
    )
  }
  private updateWindows(job: Job, result: Outcome, cfg: Config) {
    if (!job.repo.network) return
    const acc = accountKey(job.repo, job.endpoint)
    for (const [key, epoch] of [
      [acc, job.providerEpoch],
      [acc + '/' + job.source, job.sourceEpoch],
    ] as const) {
      const prev = this.window(key, cfg)
      const ceiling = key === acc ? cfg.capacity : Math.min(cfg.capacity, job.endpoint.limit)
      const w = feedback(prev, result, epoch ?? 0, Date.now(), ceiling)
      if (w !== prev)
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
    for (const other of this.rows(
      "SELECT k FROM leases WHERE k GLOB 'path:*' AND holder!=?",
      t.id,
    )) {
      if (
        [w.path, ...(w.kind === 'copy' ? [w.origin] : [])].some((p) => overlap(p, other.k.slice(5)))
      )
        throw new Busy()
    }
    for (const resource of resources(w)) {
      this.exec('INSERT OR IGNORE INTO leases(k,holder) VALUES(?,?)', resource, t.id)
      if (this.row('SELECT holder FROM leases WHERE k=?', resource).holder !== t.id)
        throw new Busy()
    }
  }
  prepared(j: Job, w: WorkspaceLease) {
    this.tx(() => {
      const t = this.task(j.task)
      check(
        j.workspace.kind === 'preparing' &&
          w.writer &&
          w.kind !== 'preparing' &&
          t.ref === j.attempt &&
          active(t),
        'Stale preparation',
      )
      this.release(t)
      this.lockWorkspace(t, w)
      check(
        this.exec(
          "UPDATE dispatch_outbox SET state='pending',job=? WHERE attempt_id=? AND state='preparing'",
          JSON.stringify({ ...j, workspace: w }),
          j.attempt,
        ).changes,
        'Preparation already closed',
      )
      t.work = w
      this.persist(t, t.phase === 'cancelling' ? 'cancelling' : 'running')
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
    return this.tx(() => {
      const result: Job[] = []
      for (const item of batch) {
        if (result.length >= limit) break
        const t = this.task(item.task)
        if (
          !['queued', 'waiting'].includes(t.phase) ||
          this.row('SELECT paused FROM runs WHERE id=?', t.run).paused
        )
          continue
        const repo = cfg.repos[t.spec.repo]
        if (
          !repo ||
          (t.node.access === 'rw' && (!repo.write || !item.work.writer)) ||
          (t.node.access === 'ro' && item.work.writer)
        ) {
          this.persist(t, 'blocked', 'Policy changed')
          continue
        }
        // P1-06: NEVER admit a Writer task whose workspace is released, in active GC reclaim,
        // or (for real Omen-managed workspaces under `state`) physically absent on disk!
        if (t.node.access === 'rw') {
          const activeRec = this.activeWorkspaceReclaim(t.id)
          const managedMissing =
            item.work.kind !== 'preparing' &&
            item.work.path.startsWith(state + sep) &&
            !existsSync(item.work.path)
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
          // Round 20 P2-01: Validate resolved archive availability inside admission BEFORE reserving
          // any slots, leases, or budget (allows historical immutable archives when prior was revised!).
          if (!this.isResumeArchiveReady(t)) {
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
        } catch {
          this.persist(t, 'blocked', 'Invalid route')
          continue
        }
        if (!route.original) {
          this.persist(t, 'blocked', 'No authorized route')
          continue
        }
        if (!route.keys.length) {
          if (t.phase !== 'waiting') this.persist(t, 'waiting', 'Capacity cooldown')
          continue
        }
        let budgetFailures = 0
        for (const key of route.keys) {
          const e = cfg.sources[key],
            attempt = id()
          this.db.exec('SAVEPOINT admit')
          try {
            this.reserveSlot('slot:', cfg.capacity, attempt)
            this.reserveSlot('endpoint:' + key + ':', e.limit, attempt)
            const acc = accountKey(repo, e)
            const accountWindow = this.window(acc, cfg),
              sourceWindow = this.window(acc + '/' + key, cfg)
            if (repo.network) {
              for (const [k, win] of [
                [acc, accountWindow],
                [acc + '/' + key, sourceWindow],
              ] as const) {
                if (win.until_ms > Date.now()) throw new Busy()
                this.reserveSlot('window:' + k + ':', win.probing ? 1 : win.width, attempt)
              }
            }
            const resumed = t.spec.resume
              ? { ref: t.resumeFrom!, session: t.resumeSession!, usage: t.resumeUsage }
              : undefined
            if (resumed?.session)
              this.reserveSlot('session:' + key + ':' + resumed.session + ':', 1, attempt)
            for (const group of [
              accountKey(repo, e),
              'e:' + key,
              ...e.groups.map((g) => 'g:' + g),
            ]) {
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
                budgetFailures++
                throw new Busy()
              }
              this.exec('INSERT INTO reserved VALUES(?,?,?)', attempt, bucket, reservation)
            }
            const deps = t.node.deps.length
              ? this.all(t.run).filter((d) => t.node.deps.includes(d.node.id))
              : []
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
              memoryMiB: estimate(cfg.admission, e, w.writer),
              generation: generation(repo, e),
              authEpoch:
                this.row('SELECT epoch FROM auth_versions WHERE account=?', accountKey(repo, e))
                  ?.epoch ?? 0,
              workspace: w,
              goal,
              timeout: cfg.timeoutMs,
              expected: t.expected,
              session: prior?.session,
              resumeFrom: prior?.ref,
              previousUsage: prior?.usage,
              submittedAt: t.createdAt ?? now,
              admittedAt: now,
            }
            let increment: number | undefined
            if (gate) {
              const { width, key: domain, extra } = layout(job, cfg.admission)
              const existing = this.row(
                `SELECT id FROM hosts h WHERE domain=? AND state!='dead' AND state IN ('starting','running')
                AND (? OR EXISTS(SELECT 1 FROM host_attempts a WHERE a.host=h.id AND a.closed=0))
                AND (SELECT count(*) FROM host_attempts a WHERE a.host=h.id AND a.closed=0)<width
                ORDER BY created LIMIT 1`,
                domain,
                Number(repo.warmMs > 0),
              )
              if (existing) increment = extra
              if (!gate.canRun(e, w.writer, increment)) throw new Busy()
              job.hostId = existing?.id ?? attempt
              job.width = width
              job.hostLimitMiB = job.memoryMiB! + extra * (width - 1)
              if (!existing)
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
            this.exec(
              'INSERT INTO dispatch_outbox VALUES(?,?,?,?)',
              attempt,
              JSON.stringify(job),
              w.kind === 'preparing' ? 'preparing' : 'pending',
              now,
            )
            this.exec("INSERT INTO actions VALUES(?,'intent','',?)", attempt, now)
            t.firstReserve ??= e.pricing?.reserve ?? 0
            if (t.prev && key !== t.prev) {
              t.switches = (t.switches ?? 0) + 1
              this.event(t, 'source_changed', t.prev + ' -> ' + key)
            }
            if (t.floor && e.tier > t.floor) t.upgrades++
            if (w.kind !== 'preparing') t.work = w
            t.prev = key
            t.epoch++
            t.tries++
            t.attemptSeq = nextN
            t.floor = e.tier
            t.ref = attempt
            t.archiveState = undefined
            t.resumable = undefined
            this.persist(t, w.kind === 'preparing' ? 'preparing' : 'running')
            this.db.exec('RELEASE admit')
            gate?.reserve(e, w.writer, increment)
            result.push(job)
            break
          } catch (error) {
            this.db.exec('ROLLBACK TO admit;RELEASE admit')
            if (!(error instanceof Busy)) throw error
          }
        }
        if (budgetFailures === route.keys.length) this.persist(t, 'blocked', 'Budget exhausted')
      }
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
      `SELECT h.*,(SELECT count(*) FROM host_attempts a WHERE a.host=h.id AND a.closed=0) AS used FROM hosts h WHERE state!='dead'`,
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
  uncertain(job: Job, reason: string) {
    const t = this.task(job.task)
    if (t.ref === job.attempt && active(t)) {
      this.exec(
        "UPDATE actions SET state='uncertain',detail=?,at=? WHERE attempt=?",
        reason,
        Date.now(),
        job.attempt,
      )
      this.persist(t, 'reconcile', reason)
    }
  }
  private cool(job: Job, result: Outcome) {
    const fault = result.fault!
    if (fault === 'auth') {
      const key = accountKey(job.repo, job.endpoint)
      const gen = generation(job.repo, job.endpoint)
      const reported =
        result.generation === 'offline' ? job.generation : (result.generation ?? job.generation)
      const epoch = this.row('SELECT epoch FROM auth_versions WHERE account=?', key)?.epoch ?? 0
      if ((reported !== undefined && reported !== gen) || epoch !== (job.authEpoch ?? 0)) return
      this.exec('INSERT OR REPLACE INTO auth_versions VALUES(?,?,?)', key, gen, epoch)
      this.exec('INSERT OR REPLACE INTO auth_exclusions VALUES(?,?,?)', job.task, key, gen)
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
  finish(job: Job, result: Outcome, cfg: Config) {
    const summary = clip(result.answer, 120)
    // P0-02 & P1-02: Bind Writer verification digest strictly to final checkpoint digest (both Git & Copy)
    // and unify Scheduler `verificationMismatch` with direct `Store.finish()` handling!
    const needsStrictWriterVerify =
      job.workspace.writer &&
      !result.prepareFailed &&
      result.fault !== 'environment_changed' &&
      !result.fault &&
      Boolean(result.verified) &&
      (result.deniedOps ?? 0) === 0 &&
      !result.uncertain &&
      Boolean(result.checkpoint)
    const writerVerifyMismatch =
      (job.workspace.writer &&
        !result.prepareFailed &&
        result.fault !== 'environment_changed' &&
        !result.fault &&
        !result.uncertain &&
        Boolean(result.verificationMismatch)) ||
      (needsStrictWriterVerify &&
        (typeof result.verifiedDigest !== 'string' ||
          !/^[0-9a-f]{64}$/.test(result.verifiedDigest) ||
          result.verifiedDigest !== result.checkpoint))
    // P1-02, P2-01 & A4: Perform ALL CAS file reading, SHA-256 verification, and workspace-backed
    // self-healing 100% OUTSIDE `BEGIN IMMEDIATE` (zero write-lock file reads!).
    const needsStrictGitCas =
      job.workspace.kind === 'git' && needsStrictWriterVerify && !writerVerifyMismatch
    const isGitWriterWithCkpt =
      job.workspace.kind === 'git' && job.workspace.writer && Boolean(result.checkpoint)

    class CasStatMutated extends Error {}

    for (let casAttempt = 0; casAttempt < 3; casAttempt++) {
      const casPrep = isGitWriterWithCkpt
        ? this.prepareGitWriterCasProofOffLock(job, result, needsStrictGitCas)
        : ({ ok: true as const, proofs: new Map<string, CasFileMeta>() })
      try {
        return this.tx(() => {
          const t = this.task(job.task)
          if (t.ref !== job.attempt || t.epoch !== job.epoch || !active(t)) return false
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
                throw new CasStatMutated('CAS object disappeared concurrently: ' + d)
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
                throw new CasStatMutated('CAS object stat changed concurrently: ' + d)
              }
            }
          }
          if (
            !this.exec(
              'UPDATE attempts SET closed=1,outcome=? WHERE id=? AND closed=0',
              willVerifyWriter && writerVerifyMismatch
                ? 'verification_mismatch'
                : willVerifyStrictCas && !casPrep.ok
                  ? 'cas_integrity_failed'
                  : result.fault || 'completed',
              job.attempt,
            ).changes
          )
            return false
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
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
            this.release(t)
            if (t.spec.resume && t.resumeFrom && t.resumeSession && t.resumeSource) {
              const jobCheck = this.inspectOutstandingResumeJob(t, job, { checkArchive: false })
              if (!jobCheck.ok) this.restoreRoutingStateFromHistoryInTx(t, [])
            }
            this.persist(
              t,
              t.phase === 'cancelling' ? 'cancelled' : 'failed',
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
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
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
            } else {
              this.release(t)
              this.persist(t, 'blocked', 'Environment changed repeatedly before dispatch')
            }
            return true
          }
          // Reached real engine execution: reset consecutive pre-dispatch environment retry counter.
          t.envRetries = 0
          this.settle(job, result)
          this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
          t.summary = summary
          t.changes = result.changes
          t.session = result.session
          if (result.session && !job.workspace.writer && !result.fault) {
            const archiveExists = existsSync(join(dir(job.attempt), 'native-session'))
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
          t.usage = result.usageCumulative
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
          this.updateWindows(job, result, cfg)
          if (
            recoverable &&
            fault !== 'host_lost' &&
            (!job.repo.network || !['limit', 'overload'].includes(fault))
          )
            this.cool(job, result)
          if (t.phase === 'cancelling' && result.uncertain) {
            this.persist(t, 'reconcile', 'Cancellation left uncertain operations')
            return true
          }
          if (t.phase === 'cancelling') {
            this.persist(t, 'cancelled')
            this.release(t)
            return true
          }
          if (result.uncertain || (job.workspace.writer && !result.checkpoint)) {
            this.persist(t, 'reconcile', 'Uncertain operation or missing snapshot')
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
          if (
            job.endpoint.pricing &&
            this.row('SELECT fault FROM health WHERE k=?', 'e:' + job.source)?.fault ===
              'cost_review'
          ) {
            this.persist(t, 'blocked', 'Verify provider charge before retry')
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
            this.persist(t, 'blocked', 'Missing verification')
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
                router = new Router(cfg)
              for (const n of nodes)
                check(router.candidates(t.spec, n.role, 0, 0).length, 'No authorized worker')
              for (const n of nodes)
                this.create(
                  t.run,
                  t.spec,
                  n,
                  t.id,
                  t.pinned,
                  t.pinned ? securityFingerprint(job.repo, job.endpoint, n.access === 'rw') : undefined,
                )
              this.create(t.run, t.spec, reviewNode(nodes), t.id, t.pinned, t.pinIdentity)
            } catch {
              this.persist(t, 'blocked', 'Invalid or unauthorized delegation')
              return true
            }
          }
          if (t.spec.workflow === 'plan' && t.node.id === reviewId) {
            const deps = this.all(t.run).filter((child) => t.node.deps.includes(child.node.id))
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
              for (const d of deps)
                if (redo.has(d.node.id)) {
                  d.input = fixes[d.node.id] ?? 'Review the updated dependencies again.'
                  this.persist(d, 'queued', 'Coordinator requested revision')
                }
              t.rounds = (t.rounds ?? 0) + 1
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
        if (e instanceof CasStatMutated && casAttempt < 2) continue
        if (e instanceof CasStatMutated) {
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
            this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", job.attempt)
            this.settle(job, result)
            this.exec('DELETE FROM leases WHERE holder=?', job.attempt)
            t.summary = summary
            t.changes = result.changes
            t.usage = result.usageCumulative
            t.expected = undefined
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
  reconcile(j: Job) {
    return this.tx(() => {
      const t = this.task(j.task)
      check(
        t.phase === 'reconcile' && t.ref === j.attempt && t.epoch === j.epoch,
        'Stale reconciliation',
      )
      if (
        this.exec(
          "UPDATE attempts SET closed=1,outcome='abandoned' WHERE id=? AND closed=0",
          j.attempt,
        ).changes
      ) {
        this.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", j.attempt)
        this.settle(j, { answer: '', uncertain: true })
      }
      this.exec('DELETE FROM leases WHERE holder=?', j.attempt)
      this.release(t)
      this.persist(t, 'cancelled', 'Operator verified stopped attempt')
      return { task: t.id, state: 'cancelled', preserved: t.work?.path }
    })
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
      for (const t of tasks) {
        if (a.op === 'cancel' && !['reconcile', 'accepted'].includes(t.phase)) {
          delete t.needsReverify
          if (active(t)) this.persist(t, 'cancelling')
          else {
            this.persist(t, 'cancelled')
            this.release(t)
          }
        }
        if (a.op === 'accept') {
          delete t.needsReverify
          this.persist(t, 'accepted')
          this.release(t)
        }
        if (a.op === 'retry' && ['failed', 'blocked'].includes(t.phase) && !t.workspaceReleasedAt) {
          delete t.needsReverify
          t.input = a.input
          this.persist(t, 'queued')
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
        ...(t.resumable === false ? { resumable: false } : {}),
        summary: summaries[i],
      })),
      pending: tasks
        .filter((t) => !finished.includes(t.phase))
        .map((t) => ({ task: t.id, state: t.phase, ref: t.ref })),
    }
  }
  ps(cfg: Config, q: PsQuery, liveSessions: ReadonlySet<string> = new Set()): PsSnapshot {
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
        (SELECT count(*) FROM host_attempts ha WHERE ha.host=h.id AND ha.closed=0) AS used,
        (SELECT a.endpoint FROM host_attempts ha JOIN attempts a ON a.id=ha.attempt WHERE ha.host=h.id ORDER BY ha.rowid DESC LIMIT 1) AS last_source,
        (SELECT json_extract(rs.spec, '$.repo') FROM host_attempts ha JOIN attempts a ON a.id=ha.attempt JOIN tasks t ON t.id=a.task LEFT JOIN run_specs rs ON rs.run=t.run WHERE ha.host=h.id ORDER BY ha.rowid DESC LIMIT 1) AS last_repo
       FROM hosts h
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
      return {
        id: String(h.id),
        state: effectiveState,
        used,
        width: Number(h.width ?? 1),
        writer: Boolean(h.writer),
        reservedMiB: mem,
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
