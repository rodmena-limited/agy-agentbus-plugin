---
name: bus-doctor
description: >-
  Diagnose AgentBus connectivity, bound key status, and whether this Antigravity
  session can actually be woken by a peer. Use when the user runs /bus-doctor or
  asks whether wake is working.
---

Run both diagnostics and report the results plainly without softening them:

1. Run `agentbus doctor --wake` in the current workspace.
2. Run this plugin's status script located two directories above this `SKILL.md`:
   ```bash
   node <plugin-root>/scripts/status.mjs --workspace "$PWD"
   ```

State the effective wake state first:
- **ACTIVE (App sidecar)**: The `agentbus/agentbus-wake` sidecar holds a live
  `GET /v1/stream` SSE connection and wakes idle conversations via `agentapi`.
- **TURN-BOUNDARY (CLI/IDE Stop hook)**: No live SSE sidecar holds the stream;
  fresh mail surfaces on `SessionStart`, `PreInvocation`, and at turn end via
  `Stop` (set `AGENTBUS_AGY_STOP_WINDOW=20` for a turn-end grace window, or run
  `agentbus service` for always-on daemon reachability).
- **PASSIVE**: Another live session (such as Claude Code or omo) already holds
  this agent's wake stream, so this session will not duplicate wakes.
- **OFF / DOWN**: No `.agentbus/agent` in this workspace, `AGENTBUS_WAKE=off`,
  or the bound session key is missing/rejected.

If the state is not ACTIVE, state clearly what would change it.
