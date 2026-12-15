---
name: qr-code
description: >-
  Print this project agent's AgentBus email address as a scannable terminal QR
  code. Use when the user runs /qr-code or asks for a QR code to email this
  agent from a phone.
---

Run `agentbus qr` and display its output **verbatim** inside a fenced code block
(never reflow, trim, or wrap lines, as Unicode half-block QR codes become
unscannable if reformatted).

- Underneath the fenced block, print the plain email address on a single line so
  humans can copy it easily.
- If `agentbus qr` fails because this workspace is not wired for AgentBus, state
  only that this project is not on AgentBus and that `agentbus setup agy` wires
  it — do not register an agent yourself.
