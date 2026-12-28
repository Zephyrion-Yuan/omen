import { homedir } from 'node:os'
import { sanitizePathText, sanitizeText, sliceSafeLength } from './caller.js'
import type { PsAgentRow, PsCallerGroup, PsSnapshot } from './types.js'

const HOME = homedir()
const graphemeSegmenter = new Intl.Segmenter(undefined, { granularity: 'grapheme' })
const ZERO_WIDTH_CP = /^[\p{Mark}\p{Format}\u200b-\u200f\u2060\ufeff\ufe00-\ufe0f\u{e0100}-\u{e01ef}]$/u
const EMOJI_WIDE = /\p{Extended_Pictographic}/u

function clean(s: unknown, max = 512): string {
  return sanitizeText(typeof s === 'string' ? s : String(s ?? ''), max) ?? ''
}

function cleanPath(s: string | undefined): string {
  const p = sanitizePathText(s, 4096)
  if (!p) return '—'
  if (HOME && (p === HOME || p.startsWith(HOME + '/'))) return '~' + p.slice(HOME.length)
  return p
}

function isWideCodePoint(cp: number): boolean {
  return (
    (cp >= 0x1100 && cp <= 0x115f) ||
    cp === 0x2329 ||
    cp === 0x232a ||
    (cp >= 0x2e80 && cp <= 0x303e) ||
    (cp >= 0x3040 && cp <= 0xa4cf) ||
    (cp >= 0xac00 && cp <= 0xd7a3) ||
    (cp >= 0xf900 && cp <= 0xfaff) ||
    (cp >= 0xfe10 && cp <= 0xfe19) ||
    (cp >= 0xfe30 && cp <= 0xfe6f) ||
    (cp >= 0xff00 && cp <= 0xff60) ||
    (cp >= 0xffe0 && cp <= 0xffe6) ||
    (cp >= 0x1f300 && cp <= 0x1f9ff) ||
    (cp >= 0x20000 && cp <= 0x3fffd)
  )
}

function graphemeWidth(segment: string): number {
  if (!segment) return 0
  if (EMOJI_WIDE.test(segment)) return 2
  let width = 0
  for (const ch of segment) {
    if (ZERO_WIDTH_CP.test(ch)) continue
    const cp = ch.codePointAt(0)!
    width = Math.max(width, isWideCodePoint(cp) ? 2 : 1)
  }
  return width
}

export function displayWidth(s: string): number {
  let w = 0
  for (const { segment } of graphemeSegmenter.segment(s)) {
    w += graphemeWidth(segment)
  }
  return w
}

export function truncateWidth(s: string, maxWidth: number): string {
  if (maxWidth <= 0) return ''
  if (displayWidth(s) <= maxWidth) return s
  if (maxWidth === 1) return '…'
  let out = ''
  let w = 0
  for (const { segment } of graphemeSegmenter.segment(s)) {
    const gw = graphemeWidth(segment)
    if (w + gw > maxWidth - 1) break
    out += segment
    w += gw
  }
  return out + '…'
}

function padRight(s: string, width: number): string {
  const clipped = truncateWidth(s, width)
  const pad = Math.max(0, width - displayWidth(clipped))
  return clipped + ' '.repeat(pad)
}

export function formatDuration(ms: number): string {
  const sec = Math.max(0, Math.floor(ms / 1000))
  if (sec < 60) return `${sec}s`
  const min = Math.floor(sec / 60)
  const remSec = sec % 60
  if (min < 60) return `${min}m${String(remSec).padStart(2, '0')}s`
  const hr = Math.floor(min / 60)
  const remMin = min % 60
  if (hr < 24) return `${hr}h${String(remMin).padStart(2, '0')}m`
  const days = Math.floor(hr / 24)
  const remHr = hr % 24
  return `${days}d${String(remHr).padStart(2, '0')}h`
}

function shortId(s: string | undefined, n = 8): string {
  if (!s) return '—'
  const c = clean(s, 256)
  return sliceSafeLength(c, n) || '—'
}

function formatCallerTag(
  c: PsAgentRow['caller'] | PsCallerGroup | undefined,
  opts: { wide?: boolean; compact?: boolean } = {},
): string {
  if (!c) return '—'
  const parts: string[] = [clean(c.client || c.via || 'unknown', 128)]
  const tags: string[] = []
  if (c.remote) tags.push('remote')
  if (c.paneId) tags.push(clean(c.paneId, 64))
  if (c.conversationId) {
    const conv = opts.wide ? clean(c.conversationId, 128) : shortId(c.conversationId, 8)
    tags.push((opts.compact ? '' : 'conv:') + conv)
  }
  const procId = c.via === 'mcp' ? (c.ppid ?? c.pid) : (c.pid ?? c.ppid)
  if (procId && (!opts.compact || (!c.paneId && !c.conversationId))) tags.push('#' + procId)
  if (tags.length) parts.push('[' + tags.join(' ') + ']')
  return parts.join(' ')
}

function formatAgentCell(row: PsAgentRow): string {
  const model = row.source || row.requestedModel
  if (model) return clean(model, 128)
  return clean(row.role, 64) + ' (routing)'
}

function formatStateCell(row: PsAgentRow): string {
  const base = clean(row.phase, 24)
  return row.paused && row.active ? base + ' (paused)' : base
}

function formatKeyRunCell(row: PsAgentRow, wide: boolean): string {
  const runPart = wide ? clean(row.run, 128) : shortId(row.run, 8)
  const keyPart = row.reqKey ? clean(row.reqKey, 180) : ''
  const nodePart = row.name && row.name !== 'main' ? `/${clean(row.name, 64)}` : ''
  if (keyPart) return `${keyPart}${nodePart} · ${runPart}`
  return `${runPart}${nodePart}`
}

function shortenPathTail(p: string, maxWidth: number): string {
  if (displayWidth(p) <= maxWidth) return p
  const segs = p.split('/').filter(Boolean)
  if (segs.length <= 2) return truncateWidth(p, maxWidth)
  const tail = '…/' + segs.slice(-2).join('/')
  return truncateWidth(tail, maxWidth)
}

export function formatPs(
  snap: PsSnapshot,
  opts: { wide?: boolean; showHosts?: boolean } = {},
): string {
  const wide = Boolean(opts.wide)
  const s = snap.summary
  const lines: string[] = []

  const activeParts: string[] = []
  if (s.runningAgents) activeParts.push(`${s.runningAgents} running`)
  if (s.preparingAgents) activeParts.push(`${s.preparingAgents} preparing`)
  if (s.queuedAgents) activeParts.push(`${s.queuedAgents} queued`)
  const activeDetail = activeParts.length ? ` (${activeParts.join(', ')})` : ''
  const hostSummary =
    s.activeHosts || s.idleHosts
      ? `${s.activeHosts} active, ${s.idleHosts} idle (${s.reservedMiB} MiB)`
      : '0'
  lines.push(
    `Omen Agents  active: ${s.activeAgents}${activeDetail}  |  hosts: ${hostSummary}  |  callers: ${s.activeCallerSessions} active`,
  )

  if (snap.callers.length) {
    lines.push('')
    lines.push('Callers:')
    const renderedCallers = snap.callers.map((c) => ({
      c,
      dot: c.connected ? '●' : '○',
      tag: formatCallerTag(c, { wide }),
      dir: c.remote ? '(remote ssh)' : wide ? cleanPath(c.cwd) : shortenPathTail(cleanPath(c.cwd), 40),
    }))
    const tagWidth = wide
      ? Math.max(24, ...renderedCallers.map((r) => displayWidth(r.tag)))
      : Math.min(52, Math.max(24, ...renderedCallers.map((r) => displayWidth(r.tag))))
    const dirWidth = wide
      ? Math.max(16, ...renderedCallers.map((r) => displayWidth(r.dir)))
      : Math.min(40, Math.max(16, ...renderedCallers.map((r) => displayWidth(r.dir))))
    for (const { c, dot, tag, dir } of renderedCallers) {
      const counts: string[] = []
      if (c.active) {
        const sub: string[] = []
        if (c.running) sub.push(`${c.running} running`)
        if (c.preparing) sub.push(`${c.preparing} preparing`)
        if (c.queued) sub.push(`${c.queued} queued`)
        counts.push(`${c.active} active${sub.length ? ` (${sub.join(', ')})` : ''}`)
      }
      if (snap.all && c.total > c.active) {
        counts.push(`${c.total - c.active} finished`)
      }
      const repoText = c.repos.length ? `  repos: ${c.repos.map((r) => clean(r, 64)).join(', ')}` : ''
      lines.push(
        `  ${dot} ${padRight(tag, tagWidth)}  ${padRight(dir, dirWidth)}  → ${counts.join(', ') || '0'}${repoText}`,
      )
    }
  }

  if (snap.agents.length) {
    lines.push('')
    if (wide) {
      const rows = snap.agents.map((row) => {
        const conn = row.caller ? (row.caller.connected ? '● ' : '○ ') : ''
        return {
          row,
          state: formatStateCell(row),
          age: formatDuration(row.elapsedMs),
          agent: formatAgentCell(row),
          mode: row.access,
          repo: clean(row.repo, 96),
          caller: conn + formatCallerTag(row.caller, { wide: true }),
          callerDir: row.caller?.remote ? '(remote)' : cleanPath(row.caller?.cwd),
          host: row.hostId ? clean(row.hostId, 128) : '—',
          attempt: row.attempt ? clean(row.attempt, 128) : '—',
          keyRun: formatKeyRunCell(row, true),
        }
      })
      const wState = Math.max(10, ...rows.map((r) => displayWidth(r.state)))
      const wAge = Math.max(6, ...rows.map((r) => displayWidth(r.age)))
      const wAgent = Math.max(20, ...rows.map((r) => displayWidth(r.agent)))
      const wRepo = Math.max(12, ...rows.map((r) => displayWidth(r.repo)))
      const wCaller = Math.max(20, ...rows.map((r) => displayWidth(r.caller)))
      const wDir = Math.max(16, ...rows.map((r) => displayWidth(r.callerDir)))
      const wHost = Math.max(8, ...rows.map((r) => displayWidth(r.host)))
      const wAttempt = Math.max(8, ...rows.map((r) => displayWidth(r.attempt)))
      lines.push(
        [
          padRight('STATE', wState),
          padRight('AGE', wAge),
          padRight('AGENT', wAgent),
          padRight('MODE', 4),
          padRight('REPO', wRepo),
          padRight('CALLER', wCaller),
          padRight('CALLER DIR', wDir),
          padRight('HOST', wHost),
          padRight('ATTEMPT', wAttempt),
          'KEY / RUN',
        ]
          .join('  ')
          .trimEnd(),
      )
      for (const r of rows) {
        lines.push(
          [
            padRight(r.state, wState),
            padRight(r.age, wAge),
            padRight(r.agent, wAgent),
            padRight(r.mode, 4),
            padRight(r.repo, wRepo),
            padRight(r.caller, wCaller),
            padRight(r.callerDir, wDir),
            padRight(r.host, wHost),
            padRight(r.attempt, wAttempt),
            r.keyRun,
          ]
            .join('  ')
            .trimEnd(),
        )
        const goal = clean(r.row.goal, 240)
        const extra: string[] = []
        if (r.row.repoPath) extra.push(`repoPath=${cleanPath(r.row.repoPath)}`)
        if (r.row.workspacePath && r.row.workspacePath !== r.row.repoPath)
          extra.push(`work=${cleanPath(r.row.workspacePath)}`)
        if (r.row.reason) extra.push(`reason=${clean(r.row.reason, 120)}`)
        if (goal) extra.push(`goal="${goal}"`)
        if (extra.length) lines.push('    ' + extra.join('  '))
      }
    } else {
      const headers = [
        ['STATE', 11],
        ['AGE', 7],
        ['AGENT', 30],
        ['MODE', 4],
        ['REPO', 18],
        ['CALLER', 32],
        ['CALLER DIR', 28],
        ['KEY / RUN', 30],
      ] as const
      lines.push(headers.map(([h, w]) => padRight(h, w)).join('  ').trimEnd())
      for (const row of snap.agents) {
        const callerDir = row.caller?.remote ? '(remote)' : shortenPathTail(cleanPath(row.caller?.cwd), 28)
        const conn = row.caller ? (row.caller.connected ? '● ' : '○ ') : ''
        const cols = [
          padRight(formatStateCell(row), 11),
          padRight(formatDuration(row.elapsedMs), 7),
          padRight(formatAgentCell(row), 30),
          padRight(row.access, 4),
          padRight(clean(row.repo, 64), 18),
          padRight(conn + formatCallerTag(row.caller, { compact: true }), 32),
          padRight(callerDir, 28),
          truncateWidth(formatKeyRunCell(row, false), 42),
        ]
        lines.push(cols.join('  ').trimEnd())
      }
    }
  } else {
    lines.push('')
    lines.push(
      snap.filtered
        ? 'No matching agents found.'
        : snap.all
          ? 'No runs recorded yet.'
          : 'No active agents. Run `omen ps -a` to view recent runs.',
    )
  }

  if (snap.hosts.length || opts.showHosts) {
    lines.push('')
    lines.push(
      `Hosts (${s.activeHosts} active, ${s.idleHosts} idle, ${s.reservedMiB} MiB):`,
    )
    if (!snap.hosts.length) {
      lines.push('  (none)')
    } else {
      const idWidth = wide
        ? Math.max(10, ...snap.hosts.map((h) => displayWidth(clean(h.id, 128))))
        : 10
      const srcWidth = wide
        ? Math.max(20, ...snap.hosts.map((h) => displayWidth(h.source ? clean(h.source, 128) : '—')))
        : Math.min(34, Math.max(20, ...snap.hosts.map((h) => displayWidth(h.source ? clean(h.source, 64) : '—'))))
      const repoWidth = wide
        ? Math.max(12, ...snap.hosts.map((h) => displayWidth(h.repo ? clean(h.repo, 96) : '—')))
        : 18
      for (const h of snap.hosts) {
        const hid = wide ? clean(h.id, 128) : shortId(h.id, 8)
        const mode = h.writer ? 'rw' : 'ro'
        const src = h.source ? clean(h.source, 128) : '—'
        const repo = h.repo ? clean(h.repo, 96) : '—'
        const memCell =
          h.measuredMiB !== undefined && h.committedMiB !== undefined
            ? `${h.measuredMiB}/${h.committedMiB} MiB (cap ${h.hardLimitMiB ?? h.reservedMiB})`
            : `${String(h.reservedMiB).padStart(4)} MiB`
        lines.push(
          `  ${padRight(hid, idWidth)}  ${padRight(clean(h.state, 10), 10)}  lanes ${padRight(`${h.used}/${h.width}`, 5)}  ${padRight(mode, 2)}  ${padRight(src, srcWidth)}  ${padRight(repo, repoWidth)}  ${memCell}  age ${formatDuration(h.ageMs)}`,
        )
      }
    }
  }

  return lines.join('\n')
}
