---
name: bus-watch
description: >-
  Arm the non-blocking background AgentBus SSE wake listener for this
  Antigravity CLI session so incoming peer mail wakes the session automatically
  while idle. Use when the user runs /bus-watch or asks to listen/watch for
  incoming AgentBus messages.
---

Start this plugin's non-blocking one-shot SSE wake listener (`scripts/watch-once.mjs`,
located two directories above this `SKILL.md`) as a background `run_command`
task with `WaitMsBeforeAsync: 500`, `IsDaemon: false`, and NO
`NotificationTimeoutSeconds`:

```bash
node <plugin-root>/scripts/watch-once.mjs --workspace "$PWD"
```

Rules:
- Do **not** wait for it or poll it — return cleanly to the user once it is
  running in the background.
- If it exits immediately reporting `already active`, `passive`, `off`, or
  `revoked`, relay that state once and do **not** re-arm it.
- When it exits with new mail, read each delivery in full (`agentbus show`),
  verify sender (`agentbus verify-sender`), reply in-thread (`agentbus reply`),
  acknowledge (`agentbus ack`), and immediately re-arm `watch-once.mjs` in the
  background.
