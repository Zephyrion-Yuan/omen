import { stripTerminalEscapes, type CallerMeta } from './types.js'

const CTRL_CHARS = /[\x00-\x1f\x7f-\x9f]/g
const graphemeSegmenter = new Intl.Segmenter(undefined, { granularity: 'grapheme' })

// Truncate without exceeding `maxLen` UTF-16 code units and without splitting surrogate pairs
// or extended grapheme clusters (combining accents, ZWJ emoji, etc.).
export function sliceSafeLength(s: string, maxLen: number): string {
  if (maxLen <= 0) return ''
  if (s.length <= maxLen) return s
  let out = ''
  for (const { segment } of graphemeSegmenter.segment(s)) {
    if (out.length + segment.length > maxLen) break
    out += segment
  }
  return out
}

export function sanitizeText(raw: unknown, maxLen: number): string | undefined {
  if (typeof raw !== 'string') return undefined
  const clean = stripTerminalEscapes(raw)
    .replace(CTRL_CHARS, ' ')
    .replace(/\s+/g, ' ')
    .trim()
  if (!clean) return undefined
  return sliceSafeLength(clean, maxLen) || undefined
}

export function sanitizePathText(raw: unknown, maxLen = 4096): string | undefined {
  if (typeof raw !== 'string') return undefined
  const clean = stripTerminalEscapes(raw).replace(CTRL_CHARS, '').trim()
  if (!clean) return undefined
  return sliceSafeLength(clean, maxLen) || undefined
}

type ClientFamily = 'agy' | 'codex' | 'claude' | 'opencode' | 'gemini'

const AGY_FAMILY_RE = /(^|[^a-z0-9])(antigravity|agy)([^a-z0-9]|$)/
const CODEX_FAMILY_RE = /(^|[^a-z0-9])codex([^a-z0-9]|$)/
const CLAUDE_FAMILY_RE = /(^|[^a-z0-9])(claude|claudecode)([^a-z0-9]|$)/
const OPENCODE_FAMILY_RE = /(^|[^a-z0-9])(opencode|open-code)([^a-z0-9]|$)/
const GEMINI_FAMILY_RE = /\bgemini(?:-run-mcp|-cli)?\b/i

function inferClientFamily(client: string | undefined): ClientFamily | undefined {
  if (!client) return undefined
  const lower = client.toLowerCase()
  if (AGY_FAMILY_RE.test(lower)) return 'agy'
  if (CODEX_FAMILY_RE.test(lower)) return 'codex'
  if (CLAUDE_FAMILY_RE.test(lower)) return 'claude'
  if (OPENCODE_FAMILY_RE.test(lower)) return 'opencode'
  if (GEMINI_FAMILY_RE.test(lower)) return 'gemini'
  return undefined
}

// Resolve client and conversationId together so an inherited config variable (e.g. CODEX_HOME)
// or parent-shell conversation ID can never attach one engine's conversation ID to another client.
function resolveClientAndConversation(
  env: NodeJS.ProcessEnv,
  via: CallerMeta['via'],
  explicitClient?: string,
): { client: string; conversationId?: string } {
  const familyConv: Record<ClientFamily, string | undefined> = {
    agy: sanitizeText(env.ANTIGRAVITY_CONVERSATION_ID, 128),
    codex: sanitizeText(env.CODEX_THREAD_ID, 128),
    claude: sanitizeText(env.CLAUDE_SESSION_ID, 128),
    opencode: sanitizeText(env.OPENCODE_SESSION_ID, 128),
    gemini: sanitizeText(env.GEMINI_SESSION_ID || env.GEMINI_CLI_SESSION_ID, 128),
  }
  const explicitFamily = inferClientFamily(explicitClient)
  if (explicitClient) {
    // Only inherit an engine-specific conversation ID when the explicit MCP client matches that
    // engine family; unrecognized third-party clients must never inherit unrelated shell env IDs.
    if (explicitFamily && familyConv[explicitFamily]) {
      return { client: explicitClient, conversationId: familyConv[explicitFamily] }
    }
    return { client: explicitClient }
  }
  // 1. Prioritize explicit conversation/session IDs over generic runtime/config vars.
  for (const fam of ['agy', 'codex', 'claude', 'opencode', 'gemini'] as const) {
    if (familyConv[fam]) return { client: fam, conversationId: familyConv[fam] }
  }
  // 2. Fall back to runtime-only markers (never global config paths like CODEX_HOME).
  if (env.ANTIGRAVITY_AGENT || env.ANTIGRAVITY_LS_VERSION) return { client: 'agy' }
  if (env.CLAUDECODE) return { client: 'claude' }
  if (env.CODEX_SANDBOX) return { client: 'codex' }
  if (env.OPENCODE) return { client: 'opencode' }
  if (env.GEMINI_CLI) return { client: 'gemini' }
  return { client: via === 'cli' ? 'omen-cli' : via === 'mcp' ? 'mcp' : 'unknown' }
}

function safeCwd(): string | undefined {
  try {
    return sanitizePathText(process.cwd(), 4096)
  } catch {
    return undefined
  }
}

export function collectCallerMeta(
  overrides: {
    via?: CallerMeta['via']
    client?: string
    clientVersion?: string
    env?: NodeJS.ProcessEnv
    cwd?: string
    pid?: number
    ppid?: number
  } = {},
): CallerMeta {
  const env = overrides.env ?? process.env
  const via = overrides.via ?? 'unknown'
  const remote = Boolean(env.OMEN_SOCKET)
  const explicitClient = sanitizeText(overrides.client, 128)
  const { client, conversationId } = resolveClientAndConversation(env, via, explicitClient)
  const clientVersion = sanitizeText(overrides.clientVersion, 64)
  const paneId = sanitizeText(env.HERDR_PANE_ID || env.TMUX_PANE, 64)
  const pid = remote ? undefined : (overrides.pid ?? process.pid)
  const rawPpid = overrides.ppid ?? process.ppid
  const ppid = remote ? undefined : typeof rawPpid === 'number' && rawPpid > 0 ? rawPpid : undefined
  const cwd = remote ? undefined : sanitizePathText(overrides.cwd ?? safeCwd(), 4096)
  return {
    via,
    client,
    ...(clientVersion ? { clientVersion } : {}),
    ...(cwd ? { cwd } : {}),
    ...(pid && Number.isInteger(pid) && pid > 0 ? { pid } : {}),
    ...(ppid && Number.isInteger(ppid) && ppid > 0 ? { ppid } : {}),
    ...(conversationId ? { conversationId } : {}),
    ...(paneId ? { paneId } : {}),
    remote,
  }
}
