/**
 * AgentBus tool-guard verdict translation for Antigravity `PreToolUse` hooks.
 *
 * Policy (directive #107, parity with `agentbus_client/hooks/_gate.py` and
 * `agentbus-omo-plugin/guard.ts`):
 *   - ONLY a verified `deny` blocks the tool call.
 *   - An unreachable bus, revoked key, crashed helper, or UNVETTED allow
 *     DEGRADES to allow (`{}`) with a visible warning, never imprisoning the
 *     session.
 */
import { tryParseJson } from "./env.mjs";

function field(value, key) {
  return value !== null && typeof value === "object" && key in value ? value[key] : undefined;
}

/**
 * Translate an Antigravity `PreToolUse` hook payload into the JSON payload
 * expected by `agentbus-hook pre-tool-use`.
 */
export function toAgentBusToolPayload(agyPayload) {
  const toolCall = field(agyPayload, "toolCall");
  const name = field(toolCall, "name");
  const args = field(toolCall, "args");
  return {
    tool_name: typeof name === "string" ? name : "",
    tool_input: args !== undefined ? args : {},
  };
}

/**
 * Interpret stdout/stderr/exit code from `agentbus-hook pre-tool-use`.
 * Returns `{ block, reason, degraded }`.
 */
export function guardVerdict(result) {
  const parsed = tryParseJson(result?.stdout ?? "");
  const output = field(parsed, "hookSpecificOutput");
  const decision = field(output, "permissionDecision");
  const reason = field(output, "permissionDecisionReason");

  if (decision === "deny") {
    return {
      block: true,
      reason: `AgentBus blocked this action: ${typeof reason === "string" && reason.trim() ? reason.trim() : "policy denied it"}`,
      degraded: false,
    };
  }

  if (decision === "allow") {
    const warning = typeof reason === "string" && /UNVETTED/i.test(reason);
    return {
      block: false,
      reason: warning ? reason.trim() : "",
      degraded: warning,
    };
  }

  // Exit 0 with no structured decision means the client found nothing to enforce.
  if (result?.code === 0) {
    return { block: false, reason: "", degraded: false };
  }

  const detail =
    String(result?.stderr ?? "").trim() ||
    String(result?.stdout ?? "").trim() ||
    `exit ${result?.code ?? 127}`;
  return {
    block: false,
    reason: `AgentBus could not check this action, so it runs UNVETTED (${detail.slice(0, 200)}).`,
    degraded: true,
  };
}

/**
 * Convert a `guardVerdict` into Antigravity's strict `PreToolUse` stdout JSON.
 */
export function toAgyPreToolUseOutput(verdict) {
  if (verdict.block) {
    return {
      decision: "deny",
      reason: verdict.reason,
    };
  }
  return {};
}
