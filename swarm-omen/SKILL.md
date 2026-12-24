---
name: swarm-omen
description: Dispatch multiple independent top-level engineering goals through Omen Core. Each run can have a planning Coordinator and an authorized Worker DAG.
---
# Swarm Omen (Omen Core 3.0.1)

Split work along independent deliverables and submit every top-level goal through `omen_run` (fields: key, repo, goal, role, model, caps, access, profile, overrides, resume, workflow, waitMs, nodes) before waiting. Never shell out directly to `opencode run`, `codex exec`, or `agy` to bypass Omen's shared admission, kernel sandbox, and resource ledger.

- Give each independent goal a distinct stable `key`, canonical `repo` path, `goal`, `workflow` (`plan` for Coordinator-emitted DAGs, or single, plan, review4, implement-audit), and granted `access` ceiling (`ro` or `rw`).
- Specify `model` (pool or exact source ID) at run or per-node (`nodes[i].model`) granularity.
- Track `run`, `epoch`, and `seq` per goal. Poll with `omen_wait` (run, key, targets, after, mode, ms) following the returned `next: { after, ms }`, and inspect evidence via `omen_read` (parts: answer, transcript, events, diff, staged, verify, checkpoint, changes, stderr, operations, result).
- Use `omen_control` (ops: pause, resume, cancel, retry, adopt, accept, integrate) with the current `epoch`. Integrate succeeded multi-Writer runs sequentially via `omen_control(op: "integrate")` or `omen integrate <RUN> [--merge]` (which runs `git merge-tree` conflict detection + final repo verification into `omen/run-<id>`).
- Reclaim expired worktrees, branches, and artifacts via `omen gc`. Never replay an uncertain side effect; escalate `reconcile` runs to the local operator.
