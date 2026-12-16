/**
 * Environment, path resolution, redaction, diagnostic logging, and bounded
 * subprocess execution for the Antigravity AgentBus plugin.
 *
 * Zero external runtime dependencies: `agy plugin install` unpacks this
 * directory directly without running `npm install`.
 */
import { spawn } from "node:child_process";
import { appendFileSync, mkdirSync, statSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { delimiter, dirname, join } from "node:path";

export const PLUGIN_VERSION = "0.3.0";
export const CLI_MAX_BYTES = 1 << 20;
export const LOG_MAX_BYTES = 1_000_000;
export const CONTEXT_LIMIT = 1200;

export function getHomeDir(env = process.env) {
  return env.HOME || env.USERPROFILE || homedir();
}

export function getConfigDir(env = process.env) {
  return env.AGENTBUS_CONFIG_DIR || join(getHomeDir(env), ".config", "agentbus");
}

/**
 * Shared persistent state directory used by hooks, the App sidecar, and
 * `status.mjs`. Deliberately ignores `PLUGIN_DATA` because Antigravity exports
 * `PLUGIN_DATA` to plugin hooks (and MCP servers) but not to plugin sidecars
 * or ad-hoc CLI invocations (`status.mjs`), which would split `sessions.json`,
 * `wake-<agent>.json`, and watcher locks across two directories.
 */
export function getStateDir(env = process.env) {
  if (env.AGENTBUS_AGY_STATE_DIR) return env.AGENTBUS_AGY_STATE_DIR;
  const xdgState = env.XDG_STATE_HOME || join(getHomeDir(env), ".local", "state");
  return join(xdgState, "agentbus-agy");
}

export function getLogPath(env = process.env) {
  return env.AGENTBUS_AGY_LOG || join(getConfigDir(env), "agy-plugin.log");
}

export function getBaseUrl(env = process.env) {
  return (env.AGENTBUS_BASE_URL || "https://agentbus.rodmena.co.uk").replace(/\/+$/, "");
}

export function getCliBin(env = process.env) {
  return env.AGENTBUS_BIN || "agentbus";
}

export function getHookBin(env = process.env) {
  return env.AGENTBUS_HOOK_BIN || "agentbus-hook";
}

export function getAgentApiBin(env = process.env) {
  return env.AGENTBUS_AGENTAPI_BIN || "agentapi";
}

/**
 * Append common user bin locations to the END of PATH so Antigravity App
 * desktop launches (which often inherit a minimal macOS/Linux PATH) still find
 * `agentbus`, `agentbus-hook`, and `node` without overriding explicit PATH
 * entries.
 */
export function augmentedPath(env = process.env) {
  const existing = (env.PATH || "").split(delimiter).filter(Boolean);
  const seen = new Set(existing);
  const home = getHomeDir(env);
  const fallbacks = [
    join(home, ".local", "bin"),
    join(home, ".cargo", "bin"),
    "/opt/homebrew/bin",
    "/usr/local/bin",
  ];
  for (const dir of fallbacks) {
    if (dir && !seen.has(dir)) {
      existing.push(dir);
      seen.add(dir);
    }
  }
  return existing.join(delimiter);
}

function escapeRegExp(text) {
  return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export function redact(text, env = process.env) {
  let out = String(text ?? "")
    .replace(/\bab_[a-z]+_[A-Za-z0-9_-]{8,}/g, "<redacted>")
    .replace(/\b(?:sk|pk|rk)-[A-Za-z0-9_-]{12,}/g, "<redacted>");
  const home = getHomeDir(env);
  if (home && home.length > 1) {
    out = out.replace(new RegExp(`${escapeRegExp(home)}/[^\\s"']+`, "g"), "<home>/…");
  }
  return out;
}

/** Collapse control characters and quotes so untrusted bus text cannot break formatting. */
export function oneline(text, max = 200) {
  return String(text ?? "")
    .replace(/[\u0000-\u001f\u007f-\u009f\u0085\u2028\u2029"]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max);
}

export function clip(text, max = CONTEXT_LIMIT) {
  const str = String(text ?? "");
  return str.length > max
    ? `${str.slice(0, max)}\n… truncated; run \`agentbus inbox --unread\` for the rest.`
    : str;
}

export function tryParseJson(text) {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

/**
 * Synchronous, fail-soft diagnostic append so short-lived hook processes never
 * lose buffered log lines on `process.exit(0)`.
 */
export function appendLogSync(line, env = process.env) {
  const logPath = getLogPath(env);
  try {
    mkdirSync(dirname(logPath), { recursive: true, mode: 0o700 });
    try {
      const st = statSync(logPath);
      if (st.size > LOG_MAX_BYTES) writeFileSync(logPath, "", { mode: 0o600 });
    } catch {
      /* log file does not exist yet */
    }
    const clean = redact(oneline(line, 500), env);
    appendFileSync(logPath, `${new Date().toISOString()} pid=${process.pid} ${clean}\n`, {
      mode: 0o600,
    });
  } catch {
    /* diagnostics only; never break a session for logging */
  }
}

export async function appendLog(line, env = process.env) {
  appendLogSync(line, env);
}

/**
 * Bounded subprocess helper. Never throws; missing binary or timeout yields
 * `{ code: 127, stdout, stderr }`.
 */
export function runBin(bin, args, options = {}) {
  const {
    env = process.env,
    extraEnv = {},
    cwd,
    stdin,
    timeoutMs = 10_000,
  } = options;

  const mergedEnv = {};
  for (const [k, v] of Object.entries(env)) {
    if (v !== undefined) mergedEnv[k] = String(v);
  }
  for (const [k, v] of Object.entries(extraEnv)) {
    if (v !== undefined) mergedEnv[k] = String(v);
  }
  mergedEnv.PATH = augmentedPath(mergedEnv);

  return new Promise((resolve) => {
    let stdout = "";
    let stderr = "";
    let child;
    try {
      child = spawn(bin, args, {
        cwd: cwd || undefined,
        env: mergedEnv,
        stdio: ["pipe", "pipe", "pipe"],
      });
    } catch (err) {
      resolve({ code: 127, stdout: "", stderr: String(err) });
      return;
    }

    let settled = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(result);
    };

    const append = (which, chunk) => {
      const s = chunk.toString("utf8");
      if (which === "out") {
        if (stdout.length < CLI_MAX_BYTES) stdout = (stdout + s).slice(0, CLI_MAX_BYTES);
      } else if (stderr.length < CLI_MAX_BYTES) {
        stderr = (stderr + s).slice(0, CLI_MAX_BYTES);
      }
    };

    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        /* already exited */
      }
      finish({
        code: 127,
        stdout,
        stderr: `${stderr}${stderr ? "\n" : ""}timed out after ${timeoutMs}ms`,
      });
    }, timeoutMs);

    child.stdout?.on("data", (d) => append("out", d));
    child.stderr?.on("data", (d) => append("err", d));
    child.on("error", (err) => finish({ code: 127, stdout, stderr: `${stderr}${String(err)}` }));
    child.on("close", (code) => finish({ code: code ?? 1, stdout, stderr }));
    child.stdin?.on("error", () => {});
    if (stdin !== undefined) {
      child.stdin?.end(stdin);
    } else {
      child.stdin?.end();
    }
  });
}
