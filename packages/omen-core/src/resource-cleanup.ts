import { randomUUID } from 'node:crypto'
import {
  existsSync,
  lstatSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  unlinkSync,
} from 'node:fs'
import { rename, rm, unlink } from 'node:fs/promises'
import { basename, dirname, join } from 'node:path'
import { state } from './paths.js'

function dirIdentity(p: string): string {
  const s = statSync(p, { bigint: true })
  return s.dev + '-' + s.ino
}

export const RESOURCE_PREFIX_BY_KIND: Record<string, { prefix: string; isDir: boolean }> = {
  candidate_stage_dir: { prefix: 'stage-', isDir: true },
  candidate_raw_stage_dir: { prefix: 'rstage-', isDir: true },
  candidate_index_dir: { prefix: 'idx-', isDir: true },
  candidate_index_file: { prefix: 'idx-', isDir: false },
  verify_exec_dir: { prefix: 'vexec-', isDir: true },
  verify_index_dir: { prefix: 'vidx-', isDir: true },
  verify_index_file: { prefix: 'vidx-', isDir: false },
  verify_frozen_dir: { prefix: 'vfy-', isDir: true },
  verify_frozen_index_dir: { prefix: 'vfyidx-', isDir: true },
}

// P0-03 & P2-02: Strict non-null physical identity verification for ALL persisted integration
// resources (`planned -> active -> removed | preserved`). If a path exists on disk WITHOUT a
// persisted matching `resource_identity` (e.g. SIGKILL after mkdir before identity capture),
// NEVER delete it — return false so recovery/GC preserves it safely!
export function safeRemoveIntegrationResourceSync(
  resPath: string,
  kind: string,
  expectedIdentity?: string | null,
): boolean {
  const spec = RESOURCE_PREFIX_BY_KIND[kind]
  if (!spec) return false
  const tmpRoot = join(state, 'tmp')
  if (!existsSync(tmpRoot)) return !existsSync(resPath)
  let canonicalTmpRoot: string
  try {
    canonicalTmpRoot = realpathSync(tmpRoot)
  } catch {
    return false
  }
  const st = lstatSync(resPath, { throwIfNoEntry: false })
  if (!st) return true
  if (!expectedIdentity || !expectedIdentity.trim()) return false
  if (st.isSymbolicLink()) return false
  if (spec.isDir ? !st.isDirectory() : !st.isFile()) return false
  let realRes: string
  try {
    realRes = realpathSync(resPath)
  } catch {
    return false
  }
  if (
    realRes !== resPath ||
    dirname(realRes) !== canonicalTmpRoot ||
    !basename(realRes).startsWith(spec.prefix)
  ) {
    return false
  }
  try {
    if (dirIdentity(realRes) !== expectedIdentity) return false
  } catch {
    return false
  }
  // B2: Atomic rename-claim + identity re-check before removal eliminates check-then-delete TOCTOU!
  const claim = join(canonicalTmpRoot, '.rm-' + randomUUID())
  try {
    renameSync(realRes, claim)
  } catch (e: any) {
    if (e?.code === 'ENOENT') return true
    return false
  }
  try {
    const claimSt = lstatSync(claim, { throwIfNoEntry: false })
    if (!claimSt) return true
    if (
      claimSt.isSymbolicLink() ||
      (spec.isDir ? !claimSt.isDirectory() : !claimSt.isFile()) ||
      dirIdentity(claim) !== expectedIdentity
    ) {
      if (!existsSync(realRes)) {
        try {
          renameSync(claim, realRes)
        } catch {}
      }
      return false
    }
    if (spec.isDir) rmSync(claim, { recursive: true, force: true })
    else unlinkSync(claim)
    return !existsSync(claim)
  } catch {
    return false
  }
}

export async function safeRemoveIntegrationResourceAsync(
  resPath: string,
  kind: string,
  expectedIdentity?: string | null,
): Promise<boolean> {
  const spec = RESOURCE_PREFIX_BY_KIND[kind]
  if (!spec) return false
  const tmpRoot = join(state, 'tmp')
  if (!existsSync(tmpRoot)) return !existsSync(resPath)
  let canonicalTmpRoot: string
  try {
    canonicalTmpRoot = realpathSync(tmpRoot)
  } catch {
    return false
  }
  const st = lstatSync(resPath, { throwIfNoEntry: false })
  if (!st) return true
  if (!expectedIdentity || !expectedIdentity.trim()) return false
  if (st.isSymbolicLink()) return false
  if (spec.isDir ? !st.isDirectory() : !st.isFile()) return false
  let realRes: string
  try {
    realRes = realpathSync(resPath)
  } catch {
    return false
  }
  if (
    realRes !== resPath ||
    dirname(realRes) !== canonicalTmpRoot ||
    !basename(realRes).startsWith(spec.prefix)
  ) {
    return false
  }
  try {
    if (dirIdentity(realRes) !== expectedIdentity) return false
  } catch {
    return false
  }
  const claim = join(canonicalTmpRoot, '.rm-' + randomUUID())
  try {
    await rename(realRes, claim)
  } catch (e: any) {
    if (e?.code === 'ENOENT') return true
    return false
  }
  try {
    const claimSt = lstatSync(claim, { throwIfNoEntry: false })
    if (!claimSt) return true
    if (
      claimSt.isSymbolicLink() ||
      (spec.isDir ? !claimSt.isDirectory() : !claimSt.isFile()) ||
      dirIdentity(claim) !== expectedIdentity
    ) {
      if (!existsSync(realRes)) {
        try {
          await rename(claim, realRes)
        } catch {}
      }
      return false
    }
    if (spec.isDir) await rm(claim, { recursive: true, force: true })
    else await unlink(claim)
    return !existsSync(claim)
  } catch {
    return false
  }
}
