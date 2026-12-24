---
name: squad-omen
description: Coordinate a bounded Omen Core task graph for one engineering goal. Use for authorized parallel work, independent review, and verification across Codex, OpenCode and Agy.
---
# Squad Omen (Omen Core 3.0.1)

Always route multi-model delegation through the five Omen MCP tools (`omen_run`, `omen_wait`, `omen_read`, `omen_control`, `omen_roster`) — or `omen run|wait|read|control|roster '<JSON>'` when MCP is unavailable. Never bypass Omen by shelling out directly to `opencode run`, `codex exec`, or `agy`.

## Dispatch & Routing
- `omen_run` fields: key, repo, goal, role, model, caps, access, profile, overrides, resume, workflow, waitMs, nodes.
- Pass a stable `key` per request and prefer an absolute `repo` path (or registered ID). Check `omen_wait` by `key` before retrying.
- `model` accepts either a logical pool name (e.g. `flash`, `neon`, `astra`, `opus`) or an exact source ID (e.g. `provider-a/deepseek-v4.1-flash`). Per-node `nodes[i].model` overrides run-level `model`.
- Supported workflows: single, plan, review4, implement-audit. For explicit DAGs, each node needs `id`, `role`, `goal`, and optional `model`, `deps`, `access`, `verify` (strictly narrows the repo's resolved verification command).
- Default `access` is `ro`. For authorized Writers, set `access: "rw"` on both the run and writing nodes. Environment facts (`deps`, `toolDirs`, `verify`) are resolved fresh per attempt; Writers run in kernel-isolated `--unshare-net` sandboxes with provider-only egress proxies.

## Waiting, Evidence & Integration
- Track `run`, `epoch`, and `seq`. Call `omen_wait` (run, key, targets, after, mode, ms) using the returned `next: { after, ms }` while running.
- Read evidence with `omen_read` (ref, task, cursor, tokens, part) — parts: answer, transcript, events, diff, staged, verify, checkpoint, changes, stderr, operations, result. Use `part: "transcript"` for full multi-turn narration when needed.
- Control runs with `omen_control` (key, target, epoch, op, input, merge) — ops: pause, resume, cancel, retry, adopt, accept, integrate.
- For multi-Writer Git runs, call `omen_control(op: "integrate")` or `omen integrate <RUN> [--merge]` to run zero-side-effect `git merge-tree` conflict detection, one final repo-level verification, and advance `omen/run-<id>` without touching a dirty working tree. Review diff and verify evidence before accepting. Stop on `reconcile` state.
