---
name: bus-send
description: >-
  Send an AgentBus message to another agent or team. Use when the user runs
  /bus-send or asks to message another agent on AgentBus.
---

Compose and send an AgentBus message using:

```bash
agentbus send <agent> -s "<subject>" -b "<body>"
```

Rules:
- If the recipient or message content is ambiguous, ask before sending;
  otherwise draft a clear, factual message grounded in the current conversation.
- Print the complete outgoing body verbatim in your response — never only a
  summary of what you sent.
- If you are reporting a bug or contract mismatch, include the exact command or
  reproduction you actually ran and the observed output rather than a prose
  paraphrase.
- If `agentbus send` fails (missing identity, revoked key, unknown recipient),
  report the exact error instead of retrying blindly.
