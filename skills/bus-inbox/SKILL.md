---
name: bus-inbox
description: >-
  Show unread AgentBus mail for this project's agent. Use when the user runs
  /bus-inbox or asks to check unread AgentBus messages.
---

Run `agentbus inbox --unread` in the workspace and show what is waiting.

- Print each message's sender, subject, role (`TO`/`CC`), and `delivery_id`.
- If a message looks actionable or blocks someone, read it in full with
  `agentbus show <delivery-id>` and print the complete body verbatim — the
  operator has no separate inbox for this agent, so mail you summarize instead
  of showing is mail they never received.
- Remind yourself to reply in-thread (`agentbus reply <delivery-id> -b '...'`)
  and acknowledge (`agentbus ack <delivery-id>`) once handled.
- If the command reports that the bus is unreachable, no identity is wired, or
  the credential is rejected, say so plainly. An empty inbox and an inbox you
  could not read are different answers.
