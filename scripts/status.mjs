#!/usr/bin/env node
/**
 * Diagnostic status inspector for the Antigravity AgentBus plugin (`/bus-status`).
 *
 * Usage:
 *   node ./scripts/status.mjs [--workspace <path>] [--json]
 */
import { readFileSync, realpathSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  getConfigDir,
  getLogPath,
  getStateDir,
  PLUGIN_VERSION,
  runBin,
  tryParseJson,
} from "./lib/env.mjs";
import { resolveIdentity, resolveKey, verifyKeyBinding } from "./lib/identity.mjs";
import {
  checkExternalWatcher,
  getRegisteredSession,
  inspectWatcherLock,
  readWatcherMeta,
  watcherLockPath,
} from "./lib/sessions.mjs";
import {
  readWakeState,
  recentWakes,
  resolveWakeRateMax,
  wakeOff,
  wakeStatePath,
} from "./lib/wake.mjs";
import { sidecarStatusPath } from "./sidecar-wake.mjs";

export async function collectStatus(options = {}) {
  const { workspace = process.cwd(), env = process.env, run = runBin } = options;
  const absWorkspace = resolve(workspace);
  const stateDir = getStateDir(env);
  const configDir = getConfigDir(env);
  const logPath = getLogPath(env);

  const id = resolveIdentity({ workspacePaths: [absWorkspace] }, env);
  const base = {
    pluginVersion: PLUGIN_VERSION,
    workspace: absWorkspace,
    configDir,
    stateDir,
    logPath,
    agent: id.agent || null,
    identitySource: id.source,
    wakeMode: "off",
    credentialPresent: false,
    credentialSource: "none",
    keyBinding: null,
    wake: null,
    sidecar: null,
    externalWatcher: null,
    registeredSession: null,
  };

  if (!id.agent) {
    if (id.source === "invalid-name") {
      base.detail = `Rejected invalid agent name in .agentbus/agent: ${id.rejected}`;
    } else if (id.source === "not-opted-in") {
      base.detail = "Workspace is not listed in agy-workspaces.txt (AGENTBUS_AGY_OPT_IN_ONLY=1).";
    } else {
      base.detail = "Off here (no .agentbus/agent at or above this workspace).";
    }
    return base;
  }

  const keyInfo = resolveKey(id.agent, env);
  base.credentialPresent = Boolean(keyInfo.key);
  base.credentialSource = keyInfo.source;

  const wakeFile = wakeStatePath(id.agent, stateDir);
  try {
    const { state, corrupt } = readWakeState(wakeFile);
    base.wake = {
      cursor: state.cursor,
      wakesLastHour: recentWakes(state.wakes).length,
      rateLimit: resolveWakeRateMax(env),
      corrupt,
      stateFile: wakeFile,
    };
  } catch (err) {
    base.wake = { error: err.message, stateFile: wakeFile };
  }

  base.registeredSession = getRegisteredSession(stateDir, id.agent);

  const lock = inspectWatcherLock(watcherLockPath(stateDir, id.agent));
  let sidecarSnapshot = null;
  try {
    sidecarSnapshot = tryParseJson(readFileSync(sidecarStatusPath(stateDir), "utf8"));
  } catch {
    /* sidecar not running yet */
  }
  const watcherMeta = readWatcherMeta(stateDir, id.agent);
  const agentSidecar = sidecarSnapshot?.agents?.[id.agent] || null;
  const liveMeta = lock.held && watcherMeta?.pid === lock.pid ? watcherMeta : null;
  const watcherKind = liveMeta?.kind || (agentSidecar && lock.held ? "sidecar" : null);
  const reportedState =
    liveMeta?.state || agentSidecar?.state || (lock.held ? "running" : "not-running");
  base.sidecar = {
    lockHeld: lock.held,
    pid: lock.pid || null,
    kind: watcherKind,
    reportedState,
    detail: liveMeta?.detail || agentSidecar?.detail || "",
  };

  if (!keyInfo.key) {
    base.wakeMode = "down";
    base.detail = `No credential found (expected ${keyInfo.keyPath}).`;
    return base;
  }

  const binding = await verifyKeyBinding(id.agent, keyInfo.key, {
    workspace: absWorkspace,
    env,
    stateDir,
    run,
  });
  base.keyBinding = binding;

  const external = await checkExternalWatcher(id.agent, keyInfo.key, {
    workspace: absWorkspace,
    env,
    run,
  });
  base.externalWatcher = external;

  if (!binding.ok && !binding.unknown) {
    base.wakeMode = "down";
    base.detail = `Refused credential: ${binding.detail}`;
  } else if (wakeOff(env)) {
    base.wakeMode = "off";
    base.detail = "AGENTBUS_WAKE=off (catch-up and tool guard remain active).";
  } else if (lock.held) {
    if (watcherKind === "watch-once") {
      base.wakeMode = `active-watch (${reportedState})`;
      base.detail = `Non-blocking SSE wake listener (pid ${lock.pid}) holds the live wake stream.`;
    } else {
      base.wakeMode = `active-sidecar (${reportedState})`;
      base.detail = `Antigravity App SSE sidecar (pid ${lock.pid}) holds the live wake stream.`;
    }
  } else if (external.held) {
    base.wakeMode = "passive";
    base.detail = `Another session holds the wake stream (${external.summary}).`;
  } else {
    const stopWindow = env.AGENTBUS_AGY_STOP_WINDOW ?? env.AGENTBUS_REWAKE_WINDOW ?? "0";
    base.wakeMode = `turn-boundary (Stop hook, window=${stopWindow}s)`;
    base.detail =
      "CLI/IDE turn-boundary wake active (catches mail at turn start and turn end). Enable the App sidecar for continuous idle SSE wake.";
  }

  return base;
}

export function formatStatusText(s) {
  if (!s.agent) {
    return [
      `AgentBus (agy plugin v${s.pluginVersion}): OFF`,
      `  Workspace: ${s.workspace}`,
      `  Reason:    ${s.detail}`,
    ].join("\n");
  }
  const lines = [
    `AgentBus (agy plugin v${s.pluginVersion}): ${s.agent}`,
    `  Workspace:    ${s.workspace} (identity from ${s.identitySource})`,
    `  Credential:   ${s.credentialPresent ? `present (${s.credentialSource})` : "MISSING"}`,
    `  Key binding:  ${s.keyBinding ? (s.keyBinding.ok ? "ok (bound session key)" : s.keyBinding.unknown ? `unverified (${s.keyBinding.detail})` : `REJECTED (${s.keyBinding.detail})`) : "not checked"}`,
    `  Wake mode:    ${s.wakeMode}`,
  ];
  if (s.wake && !s.wake.error) {
    const capLabel = s.wake.rateLimit > 0 ? String(s.wake.rateLimit) : "unlimited";
    lines.push(
      `  Wake state:   cursor ${s.wake.cursor}, ${s.wake.wakesLastHour}/${capLabel} wake(s) in last hour`,
    );
  }
  if (s.registeredSession?.conversationId) {
    lines.push(`  Conversation: ${s.registeredSession.conversationId}`);
  }
  if (s.detail) lines.push(`  Note:         ${s.detail}`);
  lines.push(`  Log:          ${s.logPath}`);
  return lines.join("\n");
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
  const args = process.argv.slice(2);
  let workspace = process.cwd();
  let jsonOut = false;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--json") jsonOut = true;
    else if (args[i] === "--workspace" && args[i + 1]) {
      workspace = args[++i];
    }
  }
  const report = await collectStatus({ workspace });
  process.stdout.write(jsonOut ? `${JSON.stringify(report, null, 2)}\n` : `${formatStatusText(report)}\n`);
}
