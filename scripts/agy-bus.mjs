#!/usr/bin/env node
/**
 * Zero-prompt Antigravity CLI launcher for AgentBus workspaces.
 *
 * When run inside a wired AgentBus workspace (`.agentbus/agent` present and
 * `AGENTBUS_WAKE !== "off"`), automatically passes `--prompt-interactive /bus-watch`
 * to `agy` so the background SSE wake listener arms immediately at launch with
 * ZERO manual user message required.
 *
 * In unwired directories, or when non-interactive flags (`-p`, `-i`, `--help`,
 * etc.) or CLI subcommands (`plugin`, `mcp`, `login`, ...) are passed, invokes
 * plain `agy` transparently.
 *
 * Tip:
 *   alias agy='node ~/.gemini/config/plugins/agentbus/scripts/agy-bus.mjs'
 */
import { spawn } from "node:child_process";
import { realpathSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { resolveIdentity } from "./lib/identity.mjs";
import { wakeOff } from "./lib/wake.mjs";

const SUBCOMMANDS = new Set([
  "acp",
  "agent",
  "agents",
  "changelog",
  "conversations",
  "help",
  "install",
  "login",
  "logout",
  "mcp",
  "mic-serve",
  "models",
  "plugin",
  "plugins",
  "remote-control",
  "update",
  "usage",
]);

const SKIP_FLAGS = new Set([
  "-p",
  "--print",
  "--prompt",
  "-i",
  "--prompt-interactive",
  "-h",
  "--help",
  "--version",
]);

export function buildAgyLaunchArgs(argv, options = {}) {
  const { cwd = process.cwd(), env = process.env } = options;
  if (wakeOff(env) || env.AGENTBUS_AGY_AUTO_WATCH === "0") {
    return [...argv];
  }

  // Respect CLI subcommands and explicit prompt/print/help flags verbatim.
  if (argv.length > 0 && SUBCOMMANDS.has(argv[0])) {
    return [...argv];
  }
  for (const arg of argv) {
    const flag = arg.split("=")[0];
    if (SKIP_FLAGS.has(flag)) return [...argv];
  }

  // Inspect `--add-dir` if supplied, otherwise current working directory.
  let hasAddDir = false;
  const workspacePaths = [];
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--add-dir" && argv[i + 1]) {
      hasAddDir = true;
      workspacePaths.push(resolve(cwd, argv[++i]));
    } else if (argv[i].startsWith("--add-dir=")) {
      hasAddDir = true;
      workspacePaths.push(resolve(cwd, argv[i].slice("--add-dir=".length)));
    }
  }
  const absCwd = resolve(cwd);
  workspacePaths.push(absCwd);

  const id = resolveIdentity({ workspacePaths }, env);
  if (!id.agent) {
    return [...argv];
  }

  // Explicitly pass `--add-dir` when omitted so Antigravity attaches the
  // workspace to the conversation immediately on `--prompt-interactive`
  // launches, ensuring SessionStart/PreInvocation/PreToolUse receive workspacePaths.
  const dirArgs = hasAddDir ? [] : ["--add-dir", id.workspace || absCwd];
  return [...dirArgs, "--prompt-interactive", "/bus-watch", ...argv];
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
  const agyBin = process.env.AGY_BIN || "agy";
  const finalArgs = buildAgyLaunchArgs(process.argv.slice(2));
  const child = spawn(agyBin, finalArgs, {
    stdio: "inherit",
    env: process.env,
  });
  child.on("error", (err) => {
    process.stderr.write(`agy-bus: failed to launch ${agyBin}: ${err.message}\n`);
    process.exit(127);
  });
  child.on("exit", (code, signal) => {
    if (signal) process.kill(process.pid, signal);
    process.exit(code ?? 0);
  });
}
