---
name: squad-omen
description: Coordinate a bounded Omen Core task graph for one engineering goal. Use for authorized parallel work, independent review, and verification across Codex, OpenCode, Agy, and Gemini Web (gemini-run-mcp).
---
# Squad Omen (Omen Core 3.1.0)

Always route multi-model delegation through the five Omen MCP tools (`omen_run`, `omen_wait`, `omen_read`, `omen_control`, `omen_roster`) — or `omen run|wait|read|control|roster '<JSON>'` when MCP is unavailable. Never bypass Omen by shelling out directly to `opencode run`, `codex exec`, `agy`, or `gemini-run-mcp`.

## Dispatch & Routing
- `omen_run` fields: key, repo, goal, role, model, caps, access, profile, overrides, resume, workflow, waitMs, context, nodes.
- Pass a stable `key` per request and prefer an absolute `repo` path (or registered ID). Check `omen_wait` by `key` before retrying.
- `model` accepts either a logical pool name (e.g. `flash`, `neon`, `astra`, `opus`, `carbon`, `helium`) or an exact source ID (e.g. `provider-a/deepseek-v4.1-flash`, `gemini/carbon`). Per-node `nodes[i].model` overrides run-level `model`.
- Supported workflows: single, plan, review4, implement-audit. For explicit DAGs, each node needs `id`, `role`, `goal`, and optional `model`, `deps`, `access`, `verify` (strictly narrows the repo's resolved verification command), and `context`.
- Default `access` is `ro`. For authorized Writers, set `access: "rw"` on both the run and writing nodes. Environment facts (`deps`, `toolDirs`, `verify`) are resolved fresh per attempt; Writers run in kernel-isolated `--unshare-net` sandboxes with provider-only egress proxies.
- For read-only cloud engines like `gemini` (Gemini Web via `gemini-run-mcp`), pass explicit `context` (`files`, `gitDiff`, `includeWriterDiff`) on `omen_run` or `nodes[i].context` so verified code/diff evidence is delivered (required for review/audit roles and post-writer audits). `gemini` is strictly read-only — never assign `access: "rw"` to it.

## Waiting, Evidence & Integration
- Track `run`, `epoch`, and `seq`. Call `omen_wait` (run, key, runs, cursors, targets, after, mode, ms) using the returned `next` while running. For multiple runs use one call with `runs: [id1, id2], mode: "any"` and handle ready results immediately.
- Read evidence with `omen_read` (ref, task, cursor, tokens, part) — parts: answer, partial, transcript, events, diff, staged, verify, checkpoint, changes, stderr, operations, result. Use `part: "transcript"` for full multi-turn narration when needed. For interrupted attempts, use `part: "partial"` to inspect the unverified final-answer draft. Pass `next` as `cursor` until null. Never treat a draft as verification.
- Control runs with `omen_control` (key, target, epoch, op, input, merge) — ops: pause, resume, cancel, retry, adopt, accept, integrate.
- For multi-Writer Git runs, call `omen_control(op: "integrate")` or `omen integrate <RUN> [--merge]` to run zero-side-effect `git merge-tree` conflict detection, one final repo-level verification, and advance `omen/run-<id>` without touching a dirty working tree. Review diff and verify evidence before accepting. Stop on `reconcile` state.
