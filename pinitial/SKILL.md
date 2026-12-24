---
name: pinitial
description: "Initialize repository governance for use with the global Omen orchestration suite (squad-omen, swarm-omen, roster-omen): inspect existing assets, propose cleanup, establish registry and agent instructions, align OpenSpec, and verify Omen Core readiness without overwriting user configuration."
---

# Pinitial — Project Initializer for Omen Suite

Pinitial is a Day-0 setup skill. `squad-omen` (Coordinator), `swarm-omen` (Root multi-goal dispatcher), and `roster-omen` (model registry) are the Day-1+ orchestration skills. Keep setup idempotent, evidence-based, and conservative.

## Operating principles

- Begin with a read-only audit. Do not edit, move, delete, or overwrite existing files before presenting material findings and receiving approval when the change could alter existing behavior or content.
- Preserve existing project conventions and user-authored instructions. Merge narrowly; never replace a whole configuration file merely to add a few rules.
- Do not assume a repository is empty or that a similarly named file is disposable.
- Do not install global software, change shell startup files, alter credentials, or modify global CLI settings without explicit authorization.
- Do not claim a check passed unless the relevant command or read operation actually ran. If shell access is unavailable, mark runtime checks NOT RUN.

## Phase 1 — Read-only audit

Inspect the repository root, nested instruction files, manifests, scripts, CI, tests, and existing governance:

- `AGENTS.md`, `GEMINI.md`, `CLAUDE.md`, and other agent instructions
- `.project/`, especially `.project/registry.yaml`
- `openspec/` and current changes
- `tools/`, `scripts/`, `bin/`, Makefile targets, package scripts, and test entrypoints
- `.gitignore` and existing scratch/temp conventions

Produce:
1. Stable asset candidates with id, status, path, entrypoint, verification, and purpose.
2. Experimental assets that should remain explicitly experimental.
3. Temporary-file candidates, with reasons and ownership uncertainty.
4. Existing instructions/configuration to preserve or carefully merge.
5. OpenSpec state and missing governance pieces.
6. Environment capabilities actually available (filesystem, shell, Git, Herdr, integrations).

Do not classify a tool as stable solely because it exists. Look for tests, documentation, usage, and a reliable entrypoint. If evidence is insufficient, mark it experimental or unknown.

## Phase 2 — Governance bootstrap

Proceed after approval of proposed changes.

### Directory layout

Create only missing directories:

```text
.project/
  decisions/
  handoffs/
.scratch/
  ultragents_runtime/
```

Use the repository's existing scratch convention if one exists. If adding `.scratch/`, add it to `.gitignore` without disturbing existing entries.

### .project/registry.yaml

Use this schema and include only evidence-backed assets:

```yaml
# Managed by pinitial and squad-omen/swarm-omen. Review before adding utilities.
assets:
  - id: example-tool
    status: stable # stable | experimental
    path: tools/example
    entrypoint: ./tools/example --help
    verification: ./tools/example test
    description: "What it does and when to reuse it"
```

Do not invent commands. Use null or an explicit TBD marker only if the project's schema permits it; otherwise omit unverified fields and document the gap.

### AGENTS.md

Create or narrowly merge project-wide rules covering:
- Asset discovery: inspect registry and existing entrypoints before implementing or downloading tools.
- Scratch isolation: keep temporary prompts, logs, and run payloads in the established scratch directory.
- Spec-driven changes: follow existing OpenSpec requirements for non-trivial changes.
- Multi-agent work: delegate single-goal worker teams through the global `squad-omen` skill (or multi-goal parallel Coordinators through `swarm-omen`), resolving models via `roster-omen`; isolate parallel writers; one integrator owns merges.
- Handoffs: report actual changed files, commit, verification evidence, blockers, and reusable assets.
- Safety: preserve user data, secrets, permissions, and uncommitted work.

Do not hardcode a particular model version, provider entitlement, or fixed Worker count into project instructions.

### GEMINI.md

If Gemini CLI uses a project-level `GEMINI.md`, add a concise bridge such as:

```markdown
@AGENTS.md

Use the global `squad-omen` skill (or `swarm-omen` for multiple independent top-level goals) with `roster-omen` for authorized multi-agent orchestration. Follow this repository's instructions and preserve existing Gemini-specific configuration.
```

Do not assume every Gemini CLI version supports every settings key. Verify the installed version's documented configuration before changing settings.

### OpenSpec

If OpenSpec is already present, inspect and preserve its configuration. If absent, propose initialization using the project's preferred package manager and the currently documented OpenSpec CLI. Do not run network installation or change lockfiles without approval. Avoid creating a placeholder change for a task that does not need one.

## Phase 3 — Verification and report

Verify what the current environment permits:

- Parse `.project/registry.yaml` with an available YAML parser, if executable access exists.
- Confirm instruction files and required directories exist and are readable.
- Check `.gitignore` behavior and ensure no user files were moved unexpectedly.
- Inspect OpenSpec structure and active change consistency.
- Check skill entrypoints and the Omen daemon with `omen roster '{"op":"list"}' when available. Inspect repository grants locally. Do not enable providers, change grants or submit paid model tasks as part of preflight.
- Report each check as PASS, FAIL, or NOT RUN, with evidence.

When shell, Git, Jobs, or deployment access is unavailable, clearly separate text/file inspection from runtime verification. Never claim scripts were executed or integrations are healthy based on file presence alone.

## Completion criteria

Pinitial is complete when the user-approved governance files are present, existing configuration is preserved, asset inventory is evidence-backed, and all available checks are reported honestly. It does not automatically install or modify global Omen skills.
