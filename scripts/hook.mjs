#!/usr/bin/env node
/**
 * Antigravity lifecycle hook entrypoint for AgentBus.
 *
 * Subcommands:
 *   session-start   Verify bound key, register conversation for sidecar, seed
 *                   wake cursor, run `agentbus-hook session-start`.
 *   pre-invocation  Debounced on invocationNum === 0: refresh session registry,
 *                   drain one-time notices, run `agentbus-hook pending`.
 *   pre-tool-use    Run `agentbus-hook pre-tool-use`; block ONLY on verified
 *                   deny, degrade to allow with a one-time UNVETTED warning.
 *   stop            Bounded turn-boundary wake when no sidecar/external watcher
 *                   owns the stream and the turn finished cleanly.
 *
 * Contract: ALWAYS prints one valid camelCase JSON object on stdout and exits 0.
 */
import { realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  appendLog,
  clip,
  getCliBin,
  getHookBin,
  getStateDir,
  oneline,
  redact,
  runBin,
  tryParseJson,
} from "./lib/env.mjs";
import { guardVerdict, toAgentBusToolPayload, toAgyPreToolUseOutput } from "./lib/guard.mjs";
import {
  isSubagentPayload,
  resolveIdentity,
  resolveKey,
  verifyKeyBinding,
} from "./lib/identity.mjs";
import {
  checkExternalWatcher,
  drainQueuedNotices,
  inspectWatcherLock,
  markOnceFlag,
  queueOnceNotice,
  registerSession,
  watcherLockPath,
} from "./lib/sessions.mjs";
import {
  evaluateWake,
  parseInboxRows,
  seedWakeCursor,
  wakeOff,
  wakeStatePath,
} from "./lib/wake.mjs";

const MAX_STOP_WINDOW_SEC = 20; // strictly under the 30s hook timeout in hooks.json

function makeInboxReader(agent, key, workspace, env, run = runBin) {
  return async (_who, argv, timeoutMs = 8_000) => {
    const res = await run(getCliBin(env), argv, {
      env,
      extraEnv: { AGENTBUS_AGENT: agent, AGENTBUS_API_KEY: key },
      cwd: workspace || undefined,
      timeoutMs,
    });
    return {
      rows: res.code === 0 ? parseInboxRows(tryParseJson(res.stdout)) : null,
      error: clip(redact(res.stderr || res.stdout || `exit ${res.code}`, env), 160),
    };
  };
}

function systemMessageResponse(parts) {
  const cleaned = parts.map((p) => String(p ?? "").trim()).filter(Boolean);
  if (cleaned.length === 0) return {};
  return {
    injectSteps: [
      {
        systemMessage: {
          systemMessage: cleaned.join("\n\n"),
        },
      },
    ],
  };
}

function parseBoundedInt(raw, fallback, min, max) {
  if (raw === undefined || raw === null || String(raw).trim() === "") return fallback;
  const n = Number.parseInt(String(raw).trim(), 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, n));
}

export async function handleSessionStart(payload, options = {}) {
  const { env = process.env, run = runBin, now = Date.now() } = options;
  if (isSubagentPayload(payload)) return {};

  const id = resolveIdentity(payload, env);
  if (id.source === "invalid-name") {
    await appendLog(`session-start rejected invalid agent name: ${oneline(id.rejected, 80)}`, env);
    return {};
  }
  if (!id.agent) return {};

  const { key, keyPath } = resolveKey(id.agent, env);
  if (!key) {
    await appendLog(`session-start: no credential for ${id.agent} (expected ${keyPath})`, env);
    return {};
  }

  const stateDir = getStateDir(env);
  const convId = typeof payload?.conversationId === "string" ? payload.conversationId : "";
  const notices = [];

  const binding = await verifyKeyBinding(id.agent, key, {
    workspace: id.workspace,
    env,
    stateDir,
    run,
    now,
  });
  if (!binding.ok && !binding.unknown) {
    await appendLog(`session-start refused ${id.agent}: ${binding.detail}`, env);
    if (!convId || markOnceFlag(stateDir, convId, "binding-refused")) {
      return systemMessageResponse([
        `AgentBus: ${id.agent} — ${binding.detail}. Run \`agentbus setup agy\` (or mint a session key bound to ${id.agent}); the plugin stays silent until then.`,
      ]);
    }
    return {};
  }
  if (!binding.ok && binding.unknown) {
    await appendLog(`session-start unverified key binding for ${id.agent}: ${binding.detail}`, env);
    if (!convId || markOnceFlag(stateDir, convId, "binding-unverified")) {
      notices.push(
        `AgentBus: could not verify the key binding for ${id.agent} (${binding.detail}); continuing unverified. Run \`agentbus doctor\` if this persists.`,
      );
    }
  }

  if (convId) {
    registerSession(stateDir, {
      agent: id.agent,
      workspace: id.workspace,
      conversationId: convId,
      now,
    });
  }

  const wakeFile = wakeStatePath(id.agent, stateDir);
  if (!wakeOff(env)) {
    const inboxFn = makeInboxReader(id.agent, key, id.workspace, env, run);
    try {
      const seeded = await seedWakeCursor(wakeFile, id.agent, inboxFn, now);
      await appendLog(
        seeded === undefined
          ? `session-start cursor seed skipped for ${id.agent}: wake lock busy`
          : `session-start cursor seeded for ${id.agent} at ${seeded}`,
        env,
      );
    } catch (err) {
      await appendLog(`session-start cursor seed failed for ${id.agent}: ${oneline(err.message, 160)}`, env);
    }

    const external = await checkExternalWatcher(id.agent, key, {
      workspace: id.workspace,
      env,
      run,
    });
    if (external.held) {
      await appendLog(`session-start: ${id.agent} is PASSIVE (held by ${external.summary})`, env);
      notices.push(
        `AgentBus: ${id.agent} is already watched by another session (${external.summary}); this Antigravity session will stay passive for wake while catch-up and the tool guard remain active.`,
      );
    }
  }

  const startRes = await run(getHookBin(env), ["session-start"], {
    env,
    extraEnv: { AGENTBUS_AGENT: id.agent, AGENTBUS_API_KEY: key },
    cwd: id.workspace || undefined,
    timeoutMs: 6_000,
  });
  const catchUp = startRes.code === 0 ? startRes.stdout.trim() : "";
  if (catchUp) {
    notices.unshift(clip(catchUp));
  }

  return systemMessageResponse(notices);
}

export async function handlePreInvocation(payload, options = {}) {
  const { env = process.env, run = runBin, now = Date.now() } = options;
  if (isSubagentPayload(payload)) return {};
  // PreInvocation fires before every model call in a turn; run once per turn.
  if (typeof payload?.invocationNum === "number" && payload.invocationNum > 0) return {};

  const id = resolveIdentity(payload, env);
  if (!id.agent) return {};

  const { key } = resolveKey(id.agent, env);
  if (!key) return {};

  const stateDir = getStateDir(env);
  const convId = typeof payload?.conversationId === "string" ? payload.conversationId : "";

  const binding = await verifyKeyBinding(id.agent, key, {
    workspace: id.workspace,
    env,
    stateDir,
    run,
    now,
  });
  if (!binding.ok && !binding.unknown) return {};

  if (convId) {
    registerSession(stateDir, {
      agent: id.agent,
      workspace: id.workspace,
      conversationId: convId,
      now,
    });
  }

  const notices = convId ? drainQueuedNotices(stateDir, convId) : [];

  const pendingRes = await run(getHookBin(env), ["pending"], {
    env,
    extraEnv: { AGENTBUS_AGENT: id.agent, AGENTBUS_API_KEY: key },
    cwd: id.workspace || undefined,
    stdin: "{}",
    timeoutMs: 8_000,
  });
  const pendingText = pendingRes.code === 0 ? pendingRes.stdout.trim() : "";
  if (pendingText) {
    notices.unshift(clip(pendingText));
  }

  return systemMessageResponse(notices);
}

export async function handlePreToolUse(payload, options = {}) {
  const { env = process.env, run = runBin } = options;
  const id = resolveIdentity(payload, env);
  if (!id.agent) return {};

  const stateDir = getStateDir(env);
  const noticeConvId =
    (typeof payload?.rootConversationId === "string" && payload.rootConversationId) ||
    (typeof payload?.conversationId === "string" && payload.conversationId) ||
    "";

  const { key } = resolveKey(id.agent, env);
  if (!key) {
    const msg = `AgentBus: workspace declares agent ${id.agent} but no credential was found; tool calls run UNVETTED until \`agentbus signin\` / bound key is restored.`;
    await appendLog(`pre-tool-use degraded (no key) for ${id.agent}`, env);
    queueOnceNotice(stateDir, noticeConvId, "guard-no-key", msg);
    return {};
  }

  const busPayload = JSON.stringify(toAgentBusToolPayload(payload));
  const res = await run(getHookBin(env), ["pre-tool-use"], {
    env,
    extraEnv: { AGENTBUS_AGENT: id.agent, AGENTBUS_API_KEY: key },
    cwd: id.workspace || undefined,
    stdin: busPayload,
    timeoutMs: 25_000,
  });

  const verdict = guardVerdict(res);
  const toolName = payload?.toolCall?.name || "unknown";
  if (verdict.block) {
    await appendLog(`pre-tool-use blocked ${toolName} for ${id.agent}: ${oneline(verdict.reason, 200)}`, env);
    return toAgyPreToolUseOutput(verdict);
  }
  if (verdict.degraded) {
    await appendLog(`pre-tool-use degraded on ${toolName} for ${id.agent}: ${oneline(verdict.reason, 200)}`, env);
    queueOnceNotice(stateDir, noticeConvId, "guard-degraded", verdict.reason);
  }
  return {};
}

export async function handleStop(payload, options = {}) {
  const { env = process.env, run = runBin, now = () => Date.now(), sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = options;
  const stop = { decision: "stop" };

  if (isSubagentPayload(payload)) return stop;
  if (payload?.continuationActive === true) return stop;
  if (payload?.fullyIdle === false) return stop;
  if (payload?.terminationReason && payload.terminationReason !== "NO_TOOL_CALL") return stop;
  if (wakeOff(env)) return stop;

  const id = resolveIdentity(payload, env);
  if (!id.agent) return stop;

  const { key } = resolveKey(id.agent, env);
  if (!key) return stop;

  const stateDir = getStateDir(env);
  const convId = typeof payload?.conversationId === "string" ? payload.conversationId : "";

  const binding = await verifyKeyBinding(id.agent, key, {
    workspace: id.workspace,
    env,
    stateDir,
    run,
    now: now(),
  });
  if (!binding.ok && !binding.unknown) return stop;

  // Yield to an active Antigravity App SSE sidecar to prevent duplicate wakes.
  const sidecarLock = inspectWatcherLock(watcherLockPath(stateDir, id.agent));
  if (sidecarLock.held) {
    await appendLog(`stop wake yielded for ${id.agent}: sidecar pid ${sidecarLock.pid} holds stream`, env);
    return stop;
  }

  // Yield to another live harness (Claude Code monitor or omo) holding this identity.
  const external = await checkExternalWatcher(id.agent, key, {
    workspace: id.workspace,
    env,
    run,
  });
  if (external.held) {
    await appendLog(`stop wake passive for ${id.agent}: held by ${external.summary}`, env);
    return stop;
  }

  const windowSec = parseBoundedInt(
    env.AGENTBUS_AGY_STOP_WINDOW ?? env.AGENTBUS_REWAKE_WINDOW,
    0,
    0,
    MAX_STOP_WINDOW_SEC,
  );
  const intervalSec = parseBoundedInt(env.AGENTBUS_REWAKE_INTERVAL, 4, 1, 10);
  const wakeFile = wakeStatePath(id.agent, stateDir);
  const inboxFn = makeInboxReader(id.agent, key, id.workspace, env, run);
  const deadline = now() + windowSec * 1000;

  let firstPass = true;
  for (;;) {
    let outcome;
    try {
      outcome = await evaluateWake(wakeFile, id.agent, inboxFn, {
        now: now(),
        recordTurnEnd: firstPass,
        log: (line) => {
          void appendLog(line, env);
        },
      });
    } catch (err) {
      await appendLog(`stop wake state error for ${id.agent}: ${oneline(err.message, 160)}`, env);
      return stop;
    }
    firstPass = false;

    if (outcome.corruptNotice && convId) {
      queueOnceNotice(stateDir, convId, "wake-corrupt", outcome.corruptNotice);
    }

    if (outcome.action === "deliver") {
      return { decision: "continue", reason: outcome.text };
    }
    if (outcome.action === "skip_backlog" || outcome.action === "rate_limited" || outcome.action === "backlog_error") {
      if (outcome.notice && convId) {
        queueOnceNotice(stateDir, convId, `wake-${outcome.action}`, outcome.notice);
      }
      return stop;
    }
    if (outcome.action === "throttled" || outcome.action === "locked" || outcome.action === "inbox_error") {
      return stop;
    }

    const remaining = deadline - now();
    if (remaining <= 0) return stop;
    await sleep(Math.min(remaining, intervalSec * 1000));
  }
}

async function readStdinJson() {
  if (process.stdin.isTTY) return {};
  const chunks = [];
  for await (const chunk of process.stdin) chunks.push(chunk);
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  const parsed = tryParseJson(raw);
  return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
}

async function main() {
  const subcommand = process.argv[2] || "";
  const payload = await readStdinJson();
  let output = subcommand === "stop" ? { decision: "stop" } : {};
  try {
    if (subcommand === "session-start") {
      output = await handleSessionStart(payload);
    } else if (subcommand === "pre-invocation") {
      output = await handlePreInvocation(payload);
    } else if (subcommand === "pre-tool-use") {
      output = await handlePreToolUse(payload);
    } else if (subcommand === "stop") {
      output = await handleStop(payload);
    }
  } catch (err) {
    await appendLog(`hook ${subcommand} unexpected error: ${oneline(String(err), 200)}`);
    output = subcommand === "stop" ? { decision: "stop" } : {};
  }
  process.stdout.write(`${JSON.stringify(output)}\n`);
}

function isMainModule() {
  if (!process.argv[1]) return false;
  try {
    return realpathSync(fileURLToPath(import.meta.url)) === realpathSync(process.argv[1]);
  } catch {
    return false;
  }
}

if (isMainModule()) {
  main().then(() => process.exit(0));
}
