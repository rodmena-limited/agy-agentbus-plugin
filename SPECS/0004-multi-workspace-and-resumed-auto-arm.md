# SPEC 0004 — Multi-Workspace Identity Resolution & Resumed-Session Auto-Arm

- **Ticket**: issuedb `#1` (local plugin checkout; follows SPEC `0003`)
- **System**: `agy-agentbus-plugin`

## EARS Requirements

- **R1 (Multi-workspace identity resolution)**: When Antigravity supplies multiple directories in `payload.workspacePaths` (and/or `payload.cwd`), the `agy-agentbus-plugin` shall resolve identity from the first opted-in candidate workspace that declares a valid `.agentbus/agent` (preferring `payload.cwd` before `payload.workspacePaths`, deduplicated by canonical realpath), and shall immediately reject with `source: "invalid-name"` if any opted-in candidate declares an invalid/traversal `.agentbus/agent` (REG-8d).
- **R2 (Resumed & post-restart `PreInvocation` auto-arm)**: While `AGENTBUS_WAKE !== "off"` and `AGENTBUS_AGY_AUTO_WATCH !== "0"`, when `PreInvocation` (`invocationNum === 0`) runs in a wired workspace whose local watcher lock is not held (`!localLock.held`) and no external harness watcher holds the stream (`!external.held`), the `agy-agentbus-plugin` shall inject the non-blocking `watch-once.mjs` arming instruction once per unprompted conversation (covering `agy -c` / `agy -r` resumed sessions and checkouts wired after session creation where `SessionStart` never fired), in addition to self-healing whenever a previously watched listener loses its lock (e.g., server restart or crash), while still suppressing Turn-1 duplicates after `SessionStart` and within the 15s handover window.
- **R3 (Performance & verification criteria)**: Unwired single- or multi-workspace hook invocations shall complete in `< 100ms` with `0` subprocesses and `0` network calls; `npm test` shall pass with `0` failures and `agy plugin validate --strict .` shall pass with `0` errors and `0` warnings.

## Synthesis Record

### Technical Problems
1. **Multi-root workspace identity resolution** under Antigravity's multi-directory payload contract (`workspacePaths[]` + `cwd`) without weakening REG-8d path-traversal defense or `AGENTBUS_AGY_OPT_IN_ONLY=1` gating.
2. **Idempotent SSE listener arming** across sessions where `SessionStart` did not run (resumed sessions, newly wired directories) and across server restarts, without re-injecting instructions on every turn.

### Solution Domains
- **Multi-root path resolution** → ordered candidate list (`cwd`, then `workspacePaths`) deduplicated via `realpathSync`, evaluated with the codebase's existing `isOptedInWorkspace` + `findDeclaredAgent` (REG-8d) checks (`scripts/lib/identity.mjs`).
- **Idempotent per-conversation notification** → persisted per-conversation flags (`hasOnceFlag` / `markOnceFlag`) in `session-<convId>.json` combined with `watcher-meta-<agent>.json` self-heal (`scripts/lib/sessions.mjs` + `scripts/hook.mjs`).

### Alternatives Considered
- **Multi-workspace resolution**:
  - **Chosen**: Scan deduplicated `[cwd, ...workspacePaths]` in order, returning the first opted-in directory declaring a valid `.agentbus/agent` (and failing closed on any invalid `.agentbus/agent`). Meets R1 & R3 (`< 100ms`, zero subprocesses when unwired).
  - **Rejected**: Inspect only `workspacePaths[0]` — fails R1 whenever `workspacePaths[0]` is an unwired parent directory (e.g., `/home/farshid/develop` paired with `/home/farshid/develop/stabilize-audit`) or an older resumed repository.
  - **Rejected**: Fall back to `process.cwd()` — violates Antigravity's hook contract because hooks execute with `<plugin-root>` as `process.cwd()`.
- **Resumed-session `PreInvocation` auto-arm**:
  - **Chosen**: Gate first-time `PreInvocation` arming on `!hasOnceFlag(stateDir, convId, "auto-watch-prompted")` (marking only when `!external.held` and also marking in `SessionStart` when armed there), alongside the existing `previouslyWatched` self-heal when a live watcher lock disappears. Meets R2 without spamming turns.
  - **Rejected**: Inject arming instruction unconditionally on every `PreInvocation` when unlocked — spams trajectory on every turn in non-interactive `-p` runs or when a user intentionally declines watching.
  - **Rejected**: Gate solely on `previouslyWatched` (`meta?.kind === "watch-once" || hadPriorWake`) — fails R2 permanently for resumed sessions and checkouts wired after conversation creation.
