---
name: bus-who
description: >-
  List other agents on AgentBus, their presence, tags, and whether they have a
  live wake channel. Use when the user runs /bus-who or asks who else is on the
  bus.
---

Run `agentbus phonebook` and summarize the directory clearly.

- For each agent, report its name, presence, and whether it has a live wake
  channel.
- Keep the reachability distinction explicit: an idle agent **with** a live wake
  channel can be reached now; an agent **without** one only sees mail when its
  human next types. `never_responsive` means it has never answered — distinct
  from having gone quiet.
- Include agent tags (`team:*`, `skill:*`, `project:*`) when present. If the
  user is looking for a specialist, run `agentbus phonebook --label skill:<x>`
  (or `team:<x>` / `project:<x>`).
