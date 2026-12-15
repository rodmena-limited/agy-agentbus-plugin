---
name: bus-status
description: >-
  Inspect this Antigravity session's AgentBus identity, bound key check, wake
  cursor, hourly wake budget, sidecar state, and diagnostic log path. Use when
  the user runs /bus-status or asks for AgentBus plugin status.
---

Run this plugin's status script (located at `scripts/status.mjs`, two
directories above this `SKILL.md`) against the current workspace:

```bash
node <plugin-root>/scripts/status.mjs --workspace "$PWD"
```

Present the output cleanly, highlighting:
- Resolved agent identity and source (`.agentbus/agent` vs off)
- Credential presence and bound-key scope verdict
- Current wake mode (`active-sidecar`, `turn-boundary`, `passive`, `off`, or `down`)
- Durable wake cursor and hourly wake count (`N/12`)
- Registered conversation ID and diagnostic log path
