import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  guardVerdict,
  toAgentBusToolPayload,
  toAgyPreToolUseOutput,
} from "../scripts/lib/guard.mjs";

describe("guard", () => {
  it("translates Antigravity toolCall payload to AgentBus tool payload", () => {
    const out = toAgentBusToolPayload({
      toolCall: {
        id: "toolu_1",
        name: "run_command",
        args: { CommandLine: "rm -rf /tmp/foo" },
      },
    });
    assert.deepEqual(out, {
      tool_name: "run_command",
      tool_input: { CommandLine: "rm -rf /tmp/foo" },
    });
  });

  it("blocks ONLY on a verified deny", () => {
    const v = guardVerdict({
      code: 0,
      stdout: JSON.stringify({
        hookSpecificOutput: {
          hookEventName: "PreToolUse",
          permissionDecision: "deny",
          permissionDecisionReason: "requires human approval via Futex",
        },
      }),
      stderr: "",
    });
    assert.equal(v.block, true);
    assert.equal(v.degraded, false);
    assert.deepEqual(toAgyPreToolUseOutput(v), {
      decision: "deny",
      reason: "AgentBus blocked this action: requires human approval via Futex",
    });
  });

  it("allows cleanly on normal allow and flags degraded on UNVETTED allow", () => {
    const ok = guardVerdict({
      code: 0,
      stdout: JSON.stringify({
        hookSpecificOutput: {
          permissionDecision: "allow",
          permissionDecisionReason: "permitted",
        },
      }),
      stderr: "",
    });
    assert.equal(ok.block, false);
    assert.equal(ok.degraded, false);
    assert.deepEqual(toAgyPreToolUseOutput(ok), {});

    const unvetted = guardVerdict({
      code: 0,
      stdout: JSON.stringify({
        hookSpecificOutput: {
          permissionDecision: "allow",
          permissionDecisionReason: "AgentBus is unreachable, so this action runs UNVETTED.",
        },
      }),
      stderr: "",
    });
    assert.equal(unvetted.block, false);
    assert.equal(unvetted.degraded, true);
    assert.match(unvetted.reason, /UNVETTED/);
    assert.deepEqual(toAgyPreToolUseOutput(unvetted), {});
  });

  it("degrades to allow when helper crashes, is missing, or prints garbage", () => {
    const missing = guardVerdict({ code: 127, stdout: "", stderr: "ENOENT agentbus-hook" });
    assert.equal(missing.block, false);
    assert.equal(missing.degraded, true);
    assert.deepEqual(toAgyPreToolUseOutput(missing), {});

    const crash = guardVerdict({ code: 1, stdout: "not json", stderr: "traceback" });
    assert.equal(crash.block, false);
    assert.equal(crash.degraded, true);
    assert.deepEqual(toAgyPreToolUseOutput(crash), {});

    const quietZero = guardVerdict({ code: 0, stdout: "", stderr: "" });
    assert.equal(quietZero.block, false);
    assert.equal(quietZero.degraded, false);
  });
});
