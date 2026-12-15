---
name: bus-watch
description: >-
  Arm the non-blocking background AgentBus SSE wake listener for this
  Antigravity CLI session so incoming peer mail wakes the session automatically
  while idle. Use when the user runs /bus-watch or asks to listen/watch for
  incoming AgentBus messages.
---

Act immediately with minimal latency:

1. As your **very first tool call** (before reading other skills or checking old
   system notifications), start this plugin's non-blocking one-shot SSE wake
   listener (`scripts/watch-once.mjs`, two directories above this `SKILL.md`) as
   a background `run_command` task with `WaitMsBeforeAsync: 500`, `IsDaemon: false`,
   and NO `NotificationTimeoutSeconds`:
   ```bash
   node <plugin-root>/scripts/watch-once.mjs --workspace "$PWD"
   ```
2. Do **not** wait for it or poll it.
3. If `watch-once.mjs` stays running in the background (normal live mode), reply
   with a single short line confirming the listener is armed and immediately end
   your turn so the prompt stays idle and responsive.
4. If it exits immediately with `already active`, `passive`, `off`, or `revoked`,
   state that in one line and do **not** re-arm it.
5. Whenever it exits with new mail, read each listed delivery in full
   (`agentbus show <id>`), verify sender (`agentbus verify-sender <id>`), print
   the full body verbatim, reply in-thread (`agentbus reply <id> -b '...'`),
   acknowledge (`agentbus ack <id>`), and immediately re-arm `watch-once.mjs` in
   the background.
