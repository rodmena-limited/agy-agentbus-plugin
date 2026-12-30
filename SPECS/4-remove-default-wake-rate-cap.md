# #4: Remove default hourly AgentBus wake cap and auto-resume when configured

- Ticket: issuedb #4
- Status: closed 2026-12-30

## EARS SPEC

- [REQ-01] When `AGENTBUS_WAKE_RATE_MAX` is unset or `0`, `evaluateWake` shall deliver wakes without applying an hourly rate limit.
  - Why: the hardcoded 12 wakes/hour limit paused autonomous multi-team sessions mid-audit and left `watch-once.mjs` permanently exited.
- [REQ-02] Where `AGENTBUS_WAKE_RATE_MAX` is a positive integer, if hourly wakes reach it, then `evaluateWake` shall return `action: "rate_limited"` with positive `retryAfterMs`.
  - Why: preserves opt-in loop protection for callers that explicitly configure a cap.
- [REQ-03] Where `AGENTBUS_WAKE_RATE_MAX` is set to a positive integer, when the oldest wake ages past 60 minutes, `evaluateWake` shall resume returning `action: "deliver"`.
  - Why: exercises both directions of the optional cap so work resumes automatically.
- [REQ-04] If `watch-once.mjs` receives `action: "rate_limited"` from `evaluateWake`, then `watch-once.mjs` shall wait until `retryAfterMs` expires and re-evaluate instead of exiting permanently.
  - Why: prevents an optional cap from leaving a session deaf after the window clears.
- [REQ-05] When `status.mjs` reports wake state, `status.mjs` shall display `"unlimited"` if `rateLimit` is `0` and the configured integer otherwise.

## SYNTHESIS

Solution domain: configurable rolling-window rate limiting in `scripts/lib/wake.mjs` and abortable backoff wait in `scripts/watch-once.mjs`; concept: `resolveWakeRateMax(env)` defaulting `WAKE_RATE_MAX` to `0` (unlimited) with opt-in `AGENTBUS_WAKE_RATE_MAX`, plus `retryAfterMs` wait loop in `watch-once.mjs`.

## VERIFICATION

- [x] REQ-01: `npm test` (`test/wake.test.mjs::does not enforce an hourly wake cap by default`) passed (65/65 total, 0 fail); with 25 wakes in the last hour and unset env, `evaluateWake` returns `action: "deliver"` and `WAKE_RATE_MAX === 0`.
- [x] REQ-02: `npm test` (`test/wake.test.mjs::enforces opt-in AGENTBUS_WAKE_RATE_MAX in both directions (block and resume)`) passed; with `AGENTBUS_WAKE_RATE_MAX=2` and 2 recent wakes, `evaluateWake` returns `action: "rate_limited"` with `retryAfterMs: 3550000`.
- [x] REQ-03: `npm test` (`test/wake.test.mjs::enforces opt-in AGENTBUS_WAKE_RATE_MAX in both directions (block and resume)`) passed; after the oldest wake ages past 60 minutes, `evaluateWake` resumes returning `action: "deliver"` and advances the cursor.
- [x] REQ-04: `npm test` (`test/watch-once.integration.test.mjs::waits for retryAfterMs and delivers instead of exiting when opt-in AGENTBUS_WAKE_RATE_MAX is hit`) passed; spawned real `scripts/watch-once.mjs` with `AGENTBUS_WAKE_RATE_MAX=1` and a wake expiring in 600ms, confirmed it waited (~1.4s), delivered `01RATE0011`, advanced cursor to `11`, and did not exit with an hourly budget message.
- [x] REQ-05: `npm test` (`test/wake.test.mjs::formats status text as unlimited when rateLimit is 0 and numeric when set`) passed; `formatStatusText` outputs `15/unlimited wake(s) in last hour` when `rateLimit === 0` and `3/20 wake(s) in last hour` when `rateLimit === 20`.
