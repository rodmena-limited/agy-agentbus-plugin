#!/usr/bin/env node
/**
 * Antigravity lifecycle hook entrypoint for AgentBus.
 *
 * Performance & reliability design:
 *   - Unwired workspaces exit in < 50ms with zero subprocesses and zero network.
 *   - `verifyKeyBinding`, `seedWakeCursor`, `evaluateWake`, and
 *     `checkExternalWatcher` use native Node.js HTTP + local PID lock scans
 *     (zero Python boots on hot paths; falls back to CLI when overridden).
 *   - `Stop` checks the local watcher lock BEFORE any network call (< 50ms yield).
 *   - `SessionStart` parallelizes independent checks and prompts interactive
 *     sessions to arm `watch-once.mjs` immediately.
 *   - `PreInvocation` debounces on `invocationNum === 0`, deduplicates pending
 *     output, suppresses Turn-1 and post-handover duplicates, and self-heals a
 *     dropped `watch-once.mjs` monitor.
 */
import { realpathSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { makeFastInboxReader } from "./lib/api.mjs";
import {
  appendLogSync,
  clip,
  getHookBin,
  getStateDir,
  oneline,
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
  consumeSkipNextPending,
  drainQueuedNotices,
  hasOnceFlag,
  inspectWatcherLock,
  markOnceFlag,
  markSessionStartHandled,
  queueOnceNotice,
  readWatcherMeta,
  registerSession,
  shouldInjectPending,
  watcherLockPath,
} from "./lib/sessions.mjs";
import {
  evaluateWake,
  readWakeState,
  seedWakeCursor,
  wakeOff,
  wakeStatePath,
} from "./lib/wake.mjs";

const MAX_STOP_WINDOW_SEC = 20; // strictly under the 30s hook timeout in hooks.json
const DEFAULT_MAX_STOP_CONTINUATIONS = 5;
const RECENT_HANDOVER_SUPPRESS_MS = 15_000;
const WATCH_ONCE_SCRIPT = join(dirname(fileURLToPath(import.meta.url)), "watch-once.mjs");

function shellQuote(value) {
  return `'${String(value).replace(/'/g, "'\\''")}'`;
}

function armWatchInstruction(agent, workspace, heading) {
  const cmd = `node ${shellQuote(WATCH_ONCE_SCRIPT)} --workspace ${shellQuote(workspace)}`;
  return (
    `${heading} Call \`run_command\` FIRST with \`WaitMsBeforeAsync: 500\`, \`IsDaemon: false\`, and no \`NotificationTimeoutSeconds\`:\n` +
    `  ${cmd}\n` +
    `Do not wait for it; continue handling the user's prompt immediately. When it exits with new mail, read each message in full, verify sender, reply in-thread, ack, and re-arm it.`
  );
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
    appendLogSync(`session-start rejected invalid agent name: ${oneline(id.rejected, 80)}`, env);
    return {};
  }
  if (!id.agent) return {};

  const { key, keyPath } = resolveKey(id.agent, env);
  if (!key) {
    appendLogSync(`session-start: no credential for ${id.agent} (expected ${keyPath})`, env);
    return {};
  }

  const stateDir = getStateDir(env);
  const convId = typeof payload?.conversationId === "string" ? payload.conversationId : "";
  const notices = [];

  // Parallelize key-binding verification and external watcher check.
  const localLock = inspectWatcherLock(watcherLockPath(stateDir, id.agent));
  const [binding, external] = await Promise.all([
    verifyKeyBinding(id.agent, key, { workspace: id.workspace, env, stateDir, run, now }),
    wakeOff(env)
      ? Promise.resolve({ held: false, summary: "", code: 0 })
      : checkExternalWatcher(id.agent, key, { workspace: id.workspace, env, run }),
  ]);

  if (!binding.ok && !binding.unknown) {
    appendLogSync(`session-start refused ${id.agent}: ${binding.detail}`, env);
    if (!convId || markOnceFlag(stateDir, convId, "binding-refused")) {
      return systemMessageResponse([
        `AgentBus: ${id.agent} — ${binding.detail}. Run \`agentbus setup agy\` (or mint a session key bound to ${id.agent}); the plugin stays silent until then.`,
      ]);
    }
    return {};
  }
  if (!binding.ok && binding.unknown) {
    appendLogSync(`session-start unverified key binding for ${id.agent}: ${binding.detail}`, env);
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

  let passive = false;
  const wakeFile = wakeStatePath(id.agent, stateDir);

  if (!wakeOff(env)) {
    const inboxFn = makeFastInboxReader(id.agent, key, {
      workspace: id.workspace,
      env,
      stateDir,
      run,
    });
    try {
      const seeded = await seedWakeCursor(wakeFile, id.agent, inboxFn, now);
      appendLogSync(
        seeded === undefined
          ? `session-start cursor seed skipped for ${id.agent}: wake lock busy`
          : `session-start cursor seeded for ${id.agent} at ${seeded}`,
        env,
      );
    } catch (err) {
      appendLogSync(
        `session-start cursor seed failed for ${id.agent}: ${oneline(err.message, 160)}`,
        env,
      );
    }

    if (external.held) {
      passive = true;
      appendLogSync(`session-start: ${id.agent} is PASSIVE (held by ${external.summary})`, env);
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

  if (convId) {
    markSessionStartHandled(stateDir, convId, catchUp);
  }

  // Place auto-arm instruction first so interactive CLI sessions connect SSE immediately.
  if (
    !wakeOff(env) &&
    !passive &&
    !localLock.held &&
    env.AGENTBUS_AGY_AUTO_WATCH !== "0" &&
    id.workspace
  ) {
    if (convId) {
      markOnceFlag(stateDir, convId, "auto-watch-prompted");
    }
    notices.unshift(
      armWatchInstruction(
        id.agent,
        id.workspace,
        `AgentBus live wake is not armed yet for ${id.agent} (interactive sessions only; skip in one-shot -p runs).`,
      ),
    );
  }

  if (catchUp) {
    notices.push(clip(catchUp));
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

  const skippedTurn1 = convId ? consumeSkipNextPending(stateDir, convId) : false;
  let recentlyHandedOver = false;
  let hadPriorWake = false;
  try {
    const { state } = readWakeState(wakeStatePath(id.agent, stateDir));
    hadPriorWake = state.wakes.length > 0;
    if (state.lastHandoverAt && now - state.lastHandoverAt < RECENT_HANDOVER_SUPPRESS_MS) {
      recentlyHandedOver = true;
    }
  } catch {
    /* best effort */
  }

  // Auto-arm & self-healing monitor check:
  //   1. Resumed conversations (`agy -c` / `agy -r`) or newly wired checkouts
  //      where `SessionStart` did not run get a one-time prompt to arm
  //      `watch-once.mjs` once no local or external watcher holds the stream.
  //   2. Agents that previously had a live `watch-once` listener (or a prior
  //      wake) whose lock disappeared outside the 15s handover window (e.g.
  //      server restart or crash) are reminded to re-arm immediately.
  if (
    !skippedTurn1 &&
    !recentlyHandedOver &&
    !wakeOff(env) &&
    env.AGENTBUS_AGY_AUTO_WATCH !== "0" &&
    id.workspace
  ) {
    const localLock = inspectWatcherLock(watcherLockPath(stateDir, id.agent));
    if (!localLock.held) {
      const meta = readWatcherMeta(stateDir, id.agent);
      const previouslyWatched = meta?.kind === "watch-once" || hadPriorWake;
      const firstTimeUnprompted =
        Boolean(convId) && !hasOnceFlag(stateDir, convId, "auto-watch-prompted");
      if (previouslyWatched || firstTimeUnprompted) {
        const external = await checkExternalWatcher(id.agent, key, {
          workspace: id.workspace,
          env,
          run,
        });
        if (!external.held) {
          if (firstTimeUnprompted) {
            markOnceFlag(stateDir, convId, "auto-watch-prompted");
          }
          const heading = previouslyWatched
            ? `AgentBus wake listener is no longer running for ${id.agent} — re-arm it to stay reachable.`
            : `AgentBus live wake is not armed yet for ${id.agent} (interactive sessions only; skip in one-shot -p runs).`;
          notices.push(armWatchInstruction(id.agent, id.workspace, heading));
        }
      }
    }
  }

  if (!skippedTurn1 && !recentlyHandedOver) {
    const pendingRes = await run(getHookBin(env), ["pending"], {
      env,
      extraEnv: { AGENTBUS_AGENT: id.agent, AGENTBUS_API_KEY: key },
      cwd: id.workspace || undefined,
      stdin: "{}",
      timeoutMs: 8_000,
    });
    const pendingText = pendingRes.code === 0 ? pendingRes.stdout.trim() : "";
    if (shouldInjectPending(stateDir, convId, pendingText)) {
      notices.unshift(clip(pendingText));
    }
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
    appendLogSync(`pre-tool-use degraded (no key) for ${id.agent}`, env);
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
    appendLogSync(
      `pre-tool-use blocked ${toolName} for ${id.agent}: ${oneline(verdict.reason, 200)}`,
      env,
    );
    return toAgyPreToolUseOutput(verdict);
  }
  if (verdict.degraded) {
    appendLogSync(
      `pre-tool-use degraded on ${toolName} for ${id.agent}: ${oneline(verdict.reason, 200)}`,
      env,
    );
    queueOnceNotice(stateDir, noticeConvId, "guard-degraded", verdict.reason);
  }
  return {};
}

export async function handleStop(payload, options = {}) {
  const {
    env = process.env,
    run = runBin,
    now = () => Date.now(),
    sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  } = options;
  const stop = { decision: "stop" };

  if (isSubagentPayload(payload)) return stop;
  if (payload?.fullyIdle === false) return stop;
  if (payload?.terminationReason && payload.terminationReason !== "NO_TOOL_CALL") return stop;
  if (wakeOff(env)) return stop;

  const maxContinuations = parseBoundedInt(
    env.AGENTBUS_AGY_MAX_STOP_CONTINUATIONS,
    DEFAULT_MAX_STOP_CONTINUATIONS,
    1,
    20,
  );
  const execNum = typeof payload?.executionNum === "number" ? payload.executionNum : 0;
  if (execNum >= maxContinuations) {
    return stop;
  }

  const id = resolveIdentity(payload, env);
  if (!id.agent) return stop;

  const stateDir = getStateDir(env);

  // Fast local check BEFORE any network or subprocess call: yield immediately
  // (< 50ms total) when an active SSE watcher (App sidecar or `watch-once.mjs`)
  // already owns this agent's stream.
  const localLock = inspectWatcherLock(watcherLockPath(stateDir, id.agent));
  if (localLock.held) {
    appendLogSync(
      `stop wake yielded for ${id.agent}: active watcher pid ${localLock.pid} holds stream`,
      env,
    );
    return stop;
  }

  const { key } = resolveKey(id.agent, env);
  if (!key) return stop;

  const convId = typeof payload?.conversationId === "string" ? payload.conversationId : "";

  const [binding, external] = await Promise.all([
    verifyKeyBinding(id.agent, key, { workspace: id.workspace, env, stateDir, run, now: now() }),
    checkExternalWatcher(id.agent, key, { workspace: id.workspace, env, run }),
  ]);
  if (!binding.ok && !binding.unknown) return stop;
  if (external.held) {
    appendLogSync(`stop wake passive for ${id.agent}: held by ${external.summary}`, env);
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
  const inboxFn = makeFastInboxReader(id.agent, key, {
      workspace: id.workspace,
      env,
      stateDir,
      run,
    });
  const deadline = now() + windowSec * 1000;

  for (;;) {
    let outcome;
    try {
      outcome = await evaluateWake(wakeFile, id.agent, inboxFn, {
        now: now(),
        recordTurnEnd: false,
        log: (line) => appendLogSync(`stop[${id.agent}] ${line}`, env),
      });
    } catch (err) {
      appendLogSync(`stop wake state error for ${id.agent}: ${oneline(err.message, 160)}`, env);
      return stop;
    }

    if (outcome.corruptNotice && convId) {
      queueOnceNotice(stateDir, convId, "wake-corrupt", outcome.corruptNotice);
    }

    if (outcome.action === "deliver") {
      return { decision: "continue", reason: outcome.text };
    }
    if (
      outcome.action === "skip_backlog" ||
      outcome.action === "rate_limited" ||
      outcome.action === "backlog_error"
    ) {
      if (outcome.notice && convId) {
        queueOnceNotice(stateDir, convId, `wake-${outcome.action}`, outcome.notice);
      }
      return stop;
    }
    if (outcome.action === "locked" || outcome.action === "inbox_error") {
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
    appendLogSync(`hook ${subcommand} unexpected error: ${oneline(String(err), 200)}`);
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
