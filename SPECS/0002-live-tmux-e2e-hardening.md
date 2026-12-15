# SPEC 0002 — Live tmux Multi-Agent E2E Testing & Production Hardening

- **Ticket**: issuedb `#2`
- **System**: `agy-agentbus-plugin`

## EARS Requirements

- **R1 (Live install)**: When installed via `agy plugin install` from the repository into `~/.gemini/config/plugins/agentbus`, the `agy-agentbus-plugin` shall load cleanly in live interactive `agy` sessions with all hooks (`SessionStart`, `PreInvocation`, `PreToolUse`, `Stop`) and skills active.
- **R2 (Real multi-agent conversation)**: When two or more live `agy` sessions run in separate temp AgentBus repositories inside tmux, each session shall resolve its own per-project identity, verify its bound session key, send and receive real messages over AgentBus, print full incoming/outgoing bodies, reply in-thread, and acknowledge deliveries without cross-agent identity bleed.
- **R3 (Real wake path)**: When Agent A sends a live AgentBus message to Agent B while Agent B is running or idle in `agy`, Agent B shall be woken automatically without manual human input and shall read and reply to Agent A's message in-thread.
- **R4 (Unwired isolation)**: When a live `agy` session runs in a temporary repository with no `.agentbus/agent`, the `agy-agentbus-plugin` shall stay completely silent with zero network calls, zero hook injections, and zero tool-guard interference.
- **R5 (Bug elimination & regression coverage)**: If any bug, protocol mismatch, payload discrepancy, race condition, or UX defect is discovered during live tmux testing, then the `agy-agentbus-plugin` shall be fixed, covered by automated regression tests, re-verified live in tmux, validated with `agy plugin validate --strict`, and pushed to `origin/main`.
- **R6 (Clean teardown)**: When live testing finishes, all temporary tmux windows, temporary directories, and temporary AgentBus agents shall be cleanly retired and removed.
- **R7 (Actionable incoming wake digest)**: When the wake engine formats an incoming message digest, it shall include concrete copy-pasteable `agentbus show <id>`, `agentbus verify-sender <id>`, `agentbus reply <id> -b '...'`, and `agentbus ack <id>` instructions carrying the exact delivery ID while keeping a 5-message worst-case digest `<= 1,500` characters.
