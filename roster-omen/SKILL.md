---
name: roster-omen
description: Inspect and configure Omen Core model sources, role pools and session routing. Use when the user asks about model availability, preferred providers, or role overrides.
---
# Roster Omen (Omen Core 3.1.0)

Use `omen_roster` (ops: list, check, show, resolve, sync, enable, disable, prefer, bind, chain, add, remove; fields: op, repo, access, role, source, pool, chain, rev, scope) to inspect grants, live per-attempt repo facts (`op: "check"`), role chains, source priorities, and cooldowns.

- **Zero-friction grants**: Repositories and `autoGrant` default to `sources: "*"` (all currently enabled model sources). Enabling a new model with `omen models enable <source>` immediately makes it routable without editing individual repo grants.
- **Session vs User scope**: `scope: "session"` supports `bind`/`chain` narrowing for a role (e.g. `{"op":"chain","role":"core_coder","chain":["astra"],"scope":"session"}`). Source priority and enablement use CLI `omen models prefer|enable|disable|sync` (or `scope: "user"` with current `rev` when `manageFromMcp` is enabled).
- **Discovery & Defaults**: Run `omen models sync` to discover Codex, OpenCode, Agy, and Gemini Web (`gemini`, after `omen auth import gemini`) endpoints and refresh disabled legacy defaults while preserving enabled user edits. `gemini` sources are read-only with `passive` quota. Run `omen models table` to inspect priorities, quotas, and EWMA latency routing stats.
- **Boundaries**: Grant `--network` for provider API access (enforced via kernel `--unshare-net` + provider-only host egress proxy with proxy-side API-key injection for HTTP OpenCode providers, and a strict 4-host Google egress allowlist for `gemini`). Add `--web` only when explicitly allowing cloud web search tools. Keep machine-specific config in `~/.config/omen/models.jsonc`.
