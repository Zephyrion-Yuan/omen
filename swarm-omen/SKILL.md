---
name: swarm-omen
description: Dispatch multiple independent top-level engineering goals through Omen Core. Each run can have a planning Coordinator and an authorized Worker DAG.
---
# Swarm Omen (Omen Core 3.1.0)

Split work along independent deliverables and submit every top-level goal through `omen_run` (fields: key, repo, goal, role, model, caps, access, profile, overrides, resume, workflow, waitMs, context, nodes) before waiting. Never shell out directly to `opencode run`, `codex exec`, `agy`, or `gemini-run-mcp` to bypass Omen's shared admission, kernel sandbox, and resource ledger.

- Give each independent goal a distinct stable `key`, canonical `repo` path, `goal`, `workflow` (`plan` for Coordinator-emitted DAGs, or single, plan, review4, implement-audit), and granted `access` ceiling (`ro` or `rw`).
- Specify `model` (pool or exact source ID) at run or per-node (`nodes[i].model`) granularity. For read-only cloud engines such as `gemini` (never `access: "rw"`), pass `context` (`files`, `gitDiff`, `includeWriterDiff`) at run or `nodes[i].context` level to deliver verified code/diff evidence.
- Track `run`, `epoch`, and `seq` per goal. Call `omen_wait` (run, key, runs, cursors, targets, after, mode, ms) ONCE for all concurrent runs with `{"runs":["id1","id2"],"mode":"any"}`. Omit ms for a long wait. Process ready tasks immediately, pass the entire returned `next` object to continue, and inspect evidence via `omen_read` (parts: answer, partial, transcript, events, diff, staged, verify, checkpoint, changes, stderr, operations, result). For interrupted attempts, use `part: "partial"` to inspect the unverified final-answer draft. Pass `next` as `cursor` until null. Never treat a draft as verification.
- Use `omen_control` (ops: pause, resume, cancel, retry, adopt, accept, integrate) with the current `epoch`. Integrate succeeded multi-Writer runs sequentially via `omen_control(op: "integrate")` or `omen integrate <RUN> [--merge]` (which runs `git merge-tree` conflict detection + final repo verification into `omen/run-<id>`).
- Reclaim expired worktrees, branches, and artifacts via `omen gc`. Never replay an uncertain side effect; escalate `reconcile` runs to the local operator.
