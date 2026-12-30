#!/usr/bin/env node
// Auto-generates squad-omen, swarm-omen, and roster-omen SKILL.md directly from dist/tools.js.
import { readFileSync, writeFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { tools } from '../dist/tools.js'

const pkg = JSON.parse(readFileSync(resolve('package.json'), 'utf8'))
const version = pkg.version
const byName = Object.fromEntries(tools.map((t) => [t.name, t]))
const props = (toolName) => Object.keys(byName[toolName]?.inputSchema?.properties ?? []).join(', ')
const readParts = byName.omen_read.inputSchema.properties.part.enum.join(', ')
const draftHint = 'For interrupted attempts, use `part: "partial"` to inspect the unverified final-answer draft. Pass `next` as `cursor` until null. Never treat a draft as verification.'
const controlOps = byName.omen_control.inputSchema.properties.op.enum.join(', ')
const rosterOps = byName.omen_roster.inputSchema.properties.op.enum.join(', ')
const workflows = byName.omen_run.inputSchema.properties.workflow.enum.join(', ')

const files = {
  'squad-omen/SKILL.md': `---
name: squad-omen
description: Coordinate a bounded Omen Core task graph for one engineering goal. Use for authorized parallel work, independent review, and verification across Codex, OpenCode, Agy, and Gemini Web (gemini-run-mcp).
---
# Squad Omen (Omen Core ${version})

Always route multi-model delegation through the five Omen MCP tools (\`omen_run\`, \`omen_wait\`, \`omen_read\`, \`omen_control\`, \`omen_roster\`) — or \`omen run|wait|read|control|roster '<JSON>'\` when MCP is unavailable. Never bypass Omen by shelling out directly to \`opencode run\`, \`codex exec\`, \`agy\`, or \`gemini-run-mcp\`.

## Dispatch & Routing
- \`omen_run\` fields: ${props('omen_run')}.
- Pass a stable \`key\` per request and prefer an absolute \`repo\` path (or registered ID). Check \`omen_wait\` by \`key\` before retrying.
- \`model\` accepts either a logical pool name (e.g. \`flash\`, \`neon\`, \`astra\`, \`opus\`, \`carbon\`, \`helium\`) or an exact source ID (e.g. \`provider-a/deepseek-v4.1-flash\`, \`gemini/carbon\`). Per-node \`nodes[i].model\` overrides run-level \`model\`.
- Supported workflows: ${workflows}. For explicit DAGs, each node needs \`id\`, \`role\`, \`goal\`, and optional \`model\`, \`deps\`, \`access\`, \`verify\` (strictly narrows the repo's resolved verification command), and \`context\`.
- Default \`access\` is \`ro\`. For authorized Writers, set \`access: "rw"\` on both the run and writing nodes. Environment facts (\`deps\`, \`toolDirs\`, \`verify\`) are resolved fresh per attempt; Writers run in kernel-isolated \`--unshare-net\` sandboxes with provider-only egress proxies.
- For read-only cloud engines like \`gemini\` (Gemini Web via \`gemini-run-mcp\`), pass explicit \`context\` (\`files\`, \`gitDiff\`, \`includeWriterDiff\`) on \`omen_run\` or \`nodes[i].context\` so verified code/diff evidence is delivered (required for review/audit roles and post-writer audits). \`gemini\` is strictly read-only — never assign \`access: "rw"\` to it.

## Waiting, Evidence & Integration
- Track \`run\`, \`epoch\`, and \`seq\`. Call \`omen_wait\` (${props('omen_wait')}) using the returned \`next\` while running. For multiple runs use one call with \`runs: [id1, id2], mode: "any"\` and handle ready results immediately.
- Read evidence with \`omen_read\` (${props('omen_read')}) — parts: ${readParts}. Use \`part: "transcript"\` for full multi-turn narration when needed. ${draftHint}
- Control runs with \`omen_control\` (${props('omen_control')}) — ops: ${controlOps}.
- For multi-Writer Git runs, call \`omen_control(op: "integrate")\` or \`omen integrate <RUN> [--merge]\` to run zero-side-effect \`git merge-tree\` conflict detection, one final repo-level verification, and advance \`omen/run-<id>\` without touching a dirty working tree. Review diff and verify evidence before accepting. Stop on \`reconcile\` state.
`,

  'swarm-omen/SKILL.md': `---
name: swarm-omen
description: Dispatch multiple independent top-level engineering goals through Omen Core. Each run can have a planning Coordinator and an authorized Worker DAG.
---
# Swarm Omen (Omen Core ${version})

Split work along independent deliverables and submit every top-level goal through \`omen_run\` (fields: ${props('omen_run')}) before waiting. Never shell out directly to \`opencode run\`, \`codex exec\`, \`agy\`, or \`gemini-run-mcp\` to bypass Omen's shared admission, kernel sandbox, and resource ledger.

- Give each independent goal a distinct stable \`key\`, canonical \`repo\` path, \`goal\`, \`workflow\` (\`plan\` for Coordinator-emitted DAGs, or ${workflows}), and granted \`access\` ceiling (\`ro\` or \`rw\`).
- Specify \`model\` (pool or exact source ID) at run or per-node (\`nodes[i].model\`) granularity. For read-only cloud engines such as \`gemini\` (never \`access: "rw"\`), pass \`context\` (\`files\`, \`gitDiff\`, \`includeWriterDiff\`) at run or \`nodes[i].context\` level to deliver verified code/diff evidence.
- Track \`run\`, \`epoch\`, and \`seq\` per goal. Call \`omen_wait\` (${props('omen_wait')}) ONCE for all concurrent runs with \`{"runs":["id1","id2"],"mode":"any"}\`. Omit ms for a long wait. Process ready tasks immediately, pass the entire returned \`next\` object to continue, and inspect evidence via \`omen_read\` (parts: ${readParts}). ${draftHint}
- Use \`omen_control\` (ops: ${controlOps}) with the current \`epoch\`. Integrate succeeded multi-Writer runs sequentially via \`omen_control(op: "integrate")\` or \`omen integrate <RUN> [--merge]\` (which runs \`git merge-tree\` conflict detection + final repo verification into \`omen/run-<id>\`).
- Reclaim expired worktrees, branches, and artifacts via \`omen gc\`. Never replay an uncertain side effect; escalate \`reconcile\` runs to the local operator.
`,

  'roster-omen/SKILL.md': `---
name: roster-omen
description: Inspect and configure Omen Core model sources, role pools and session routing. Use when the user asks about model availability, preferred providers, or role overrides.
---
# Roster Omen (Omen Core ${version})

Use \`omen_roster\` (ops: ${rosterOps}; fields: ${props('omen_roster')}) to inspect grants, live per-attempt repo facts (\`op: "check"\`), role chains, source priorities, and cooldowns.

- **Zero-friction grants**: Repositories and \`autoGrant\` default to \`sources: "*"\` (all currently enabled model sources). Enabling a new model with \`omen models enable <source>\` immediately makes it routable without editing individual repo grants.
- **Session vs User scope**: \`scope: "session"\` supports \`bind\`/\`chain\` narrowing for a role (e.g. \`{"op":"chain","role":"core_coder","chain":["astra"],"scope":"session"}\`). Source priority and enablement use CLI \`omen models prefer|enable|disable|sync\` (or \`scope: "user"\` with current \`rev\` when \`manageFromMcp\` is enabled).
- **Discovery & Defaults**: Run \`omen models sync\` to discover Codex, OpenCode, Agy, and Gemini Web (\`gemini\`, after \`omen auth import gemini\`) endpoints and refresh disabled legacy defaults while preserving enabled user edits. \`gemini\` sources are read-only with \`passive\` quota. Run \`omen models table\` to inspect priorities, quotas, and EWMA latency routing stats.
- **Boundaries**: Grant \`--network\` for provider API access (enforced via kernel \`--unshare-net\` + provider-only host egress proxy with proxy-side API-key injection for HTTP OpenCode providers, and a strict 4-host Google egress allowlist for \`gemini\`). Add \`--web\` only when explicitly allowing cloud web search tools. Keep machine-specific config in \`~/.config/omen/models.jsonc\`.
`,
}

for (const [rel, body] of Object.entries(files)) {
  writeFileSync(resolve(rel), body, 'utf8')
}
console.log('Synced SKILL.md files for Omen Core', version, ':', Object.keys(files).join(', '))
