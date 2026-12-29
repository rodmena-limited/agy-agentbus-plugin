/**
 * Per-project identity, REG-8d path-traversal defense, linked git worktree
 * bleed detection (#129), bound-key loading, and `whoami` scope verification.
 */
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, realpathSync, renameSync, statSync, writeFileSync } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { apiWhoami, useNativeHttp } from "./api.mjs";
import { getCliBin, getConfigDir, runBin, tryParseJson } from "./env.mjs";

/** Strict allowlist matching agentbus_client `bound_env_filename` (REG-8d). */
export const AGENT_NAME_RE = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/;

const DEFAULT_BINDING_CACHE_MS = 300_000;

export function isValidAgentName(name) {
  return typeof name === "string" && AGENT_NAME_RE.test(name) && !name.includes("..");
}

function isExistingDir(p) {
  if (typeof p !== "string" || !p || !isAbsolute(p)) return false;
  try {
    return statSync(p).isDirectory();
  } catch {
    return false;
  }
}

/**
 * Extract the primary workspace directory from an Antigravity hook payload.
 * Never falls back to `process.cwd()`, because Antigravity runs plugin hooks
 * with `<plugin-root>` as cwd.
 */
export function extractWorkspace(payload) {
  if (!payload || typeof payload !== "object") return "";
  if (Array.isArray(payload.workspacePaths)) {
    for (const candidate of payload.workspacePaths) {
      if (isExistingDir(candidate)) return candidate;
    }
  }
  if (isExistingDir(payload.cwd)) return payload.cwd;
  return "";
}

/**
 * Extract all existing absolute candidate directories from an Antigravity hook
 * payload, deduplicated by canonical realpath. Checks `payload.cwd` first when
 * present (so multi-workspace/resumed sessions prefer the active directory when
 * wired), followed by every existing entry in `payload.workspacePaths` in order.
 * Never falls back to `process.cwd()`.
 */
export function extractWorkspaces(payload) {
  if (!payload || typeof payload !== "object") return [];
  const candidates = [];
  const seen = new Set();
  const push = (p) => {
    if (!isExistingDir(p)) return;
    const canon = safeRealpath(p);
    if (seen.has(canon)) return;
    seen.add(canon);
    candidates.push(p);
  };
  if (isExistingDir(payload.cwd)) push(payload.cwd);
  if (Array.isArray(payload.workspacePaths)) {
    for (const candidate of payload.workspacePaths) push(candidate);
  }
  return candidates;
}

/**
 * True when the hook payload belongs to a delegated subagent rather than a
 * top-level conversation (Antigravity CLI v1.5.22+ / App v2.38.0+).
 */
export function isSubagentPayload(payload) {
  if (!payload || typeof payload !== "object") return false;
  const rootId = typeof payload.rootConversationId === "string" ? payload.rootConversationId : "";
  const convId = typeof payload.conversationId === "string" ? payload.conversationId : "";
  return Boolean(rootId && convId && rootId !== convId);
}

function safeRealpath(p) {
  try {
    return realpathSync(p);
  } catch {
    return resolve(p);
  }
}

/**
 * Optional strict checkout opt-in (`AGENTBUS_AGY_OPT_IN_ONLY=1`), interoperable
 * with `agentbus setup agy`'s `agy-workspaces.txt`.
 */
export function isOptedInWorkspace(workspace, env = process.env) {
  if (env.AGENTBUS_AGY_OPT_IN_ONLY !== "1") return true;
  const listing = join(getConfigDir(env), "agy-workspaces.txt");
  let text;
  try {
    text = readFileSync(listing, "utf8");
  } catch {
    return false;
  }
  const wanted = safeRealpath(workspace);
  for (const rawLine of text.split(/\r?\n/)) {
    const trimmed = rawLine.trim();
    if (!trimmed) continue;
    const candidate = safeRealpath(trimmed);
    if (wanted === candidate || wanted.startsWith(`${candidate}/`)) return true;
  }
  return false;
}

/**
 * Read `.agentbus/agent` directly inside `dir`.
 * Returns `{ present, valid, agent, raw }`.
 */
export function readDeclaredAgentFile(dir) {
  const filePath = join(dir, ".agentbus", "agent");
  let text;
  try {
    if (!statSync(filePath).isFile()) return { present: false, valid: false, agent: "", raw: "" };
    text = readFileSync(filePath, "utf8");
  } catch {
    return { present: false, valid: false, agent: "", raw: "" };
  }
  const raw = text.trim();
  if (!raw) return { present: false, valid: false, agent: "", raw: "" };
  if (!isValidAgentName(raw)) {
    return { present: true, valid: false, agent: "", raw };
  }
  return { present: true, valid: true, agent: raw, raw };
}

/**
 * Walk upward from `workspace` looking for the nearest `.agentbus/agent`.
 * Stops immediately if an invalid (e.g. path-traversal) `.agentbus/agent` is
 * encountered so a hostile repo cannot fall through to a parent or env var.
 */
export function findDeclaredAgent(workspace) {
  let dir = resolve(workspace);
  for (;;) {
    const found = readDeclaredAgentFile(dir);
    if (found.present) {
      return {
        agent: found.valid ? found.agent : "",
        root: dir,
        invalid: !found.valid,
        raw: found.raw,
      };
    }
    const parent = dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}

function findGitEntry(workspace) {
  let dir = resolve(workspace);
  for (;;) {
    const gitPath = join(dir, ".git");
    try {
      const st = statSync(gitPath);
      return { root: dir, gitPath, isFile: st.isFile() };
    } catch {
      /* keep walking up */
    }
    const parent = dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}

/**
 * Detect linked git worktree identity bleed (#129) purely from disk (immune to
 * `GIT_DIR` poisoning). Returns this linked worktree's own declared agent when
 * `envAgent` provably equals the main worktree's declared agent.
 */
export function resolveWorktreeBleed(workspace, envAgent) {
  if (!workspace || !envAgent) return null;
  try {
    const entry = findGitEntry(workspace);
    if (!entry || !entry.isFile) return null;
    const pointer = readFileSync(entry.gitPath, "utf8");
    const match = pointer.match(/^\s*gitdir:\s*(.+?)\s*$/m);
    if (!match) return null;
    const gitDir = resolve(entry.root, match[1]);
    const commonRaw = readFileSync(join(gitDir, "commondir"), "utf8").trim();
    if (!commonRaw) return null;
    const commonDir = resolve(gitDir, commonRaw);
    if (safeRealpath(commonDir) === safeRealpath(gitDir)) return null;

    const mainRoot = dirname(commonDir);
    const own = readDeclaredAgentFile(entry.root);
    const main = readDeclaredAgentFile(mainRoot);
    if (own.valid && own.agent !== envAgent && main.valid && main.agent === envAgent) {
      return own.agent;
    }
  } catch {
    /* not a linked worktree or unreadable */
  }
  return null;
}

/**
 * Resolve the acting AgentBus identity for an Antigravity hook invocation.
 *
 * Workspace-first by design: Antigravity plugins are machine-wide, so an
 * ambient shell `$AGENTBUS_AGENT` must NEVER hijack a workspace that declares
 * its own `.agentbus/agent` or activate an unrelated project.
 */
export function resolveIdentity(payload, env = process.env) {
  const workspaces = extractWorkspaces(payload);

  if (workspaces.length > 0) {
    let firstOptedIn = "";
    for (const workspace of workspaces) {
      if (!isOptedInWorkspace(workspace, env)) {
        continue;
      }
      if (!firstOptedIn) firstOptedIn = workspace;
      const declared = findDeclaredAgent(workspace);
      if (declared) {
        if (declared.invalid) {
          return {
            agent: "",
            workspace,
            projectRoot: declared.root,
            source: "invalid-name",
            rejected: declared.raw,
          };
        }
        return {
          agent: declared.agent,
          workspace,
          projectRoot: declared.root,
          source: "workspace-file",
        };
      }
    }

    if (!firstOptedIn) {
      return { agent: "", workspace: workspaces[0], projectRoot: "", source: "not-opted-in" };
    }

    if (env.AGENTBUS_AGY_ALLOW_ENV_AGENT === "1") {
      const envAgent = String(env.AGENTBUS_AGENT || "").trim();
      if (!envAgent) return { agent: "", workspace: firstOptedIn, projectRoot: "", source: "none" };
      if (!isValidAgentName(envAgent)) {
        return {
          agent: "",
          workspace: firstOptedIn,
          projectRoot: "",
          source: "invalid-name",
          rejected: envAgent,
        };
      }
      const corrected = resolveWorktreeBleed(firstOptedIn, envAgent);
      return {
        agent: corrected || envAgent,
        workspace: firstOptedIn,
        projectRoot: firstOptedIn,
        source: corrected ? "worktree-bleed-corrected" : "env",
      };
    }

    return { agent: "", workspace: firstOptedIn, projectRoot: "", source: "none" };
  }

  // No workspace in payload: stay silent unless explicitly opted into env mode.
  if (env.AGENTBUS_AGY_ALLOW_ENV_AGENT === "1") {
    const envAgent = String(env.AGENTBUS_AGENT || "").trim();
    if (envAgent && isValidAgentName(envAgent)) {
      return { agent: envAgent, workspace: "", projectRoot: "", source: "env" };
    }
    if (envAgent) {
      return { agent: "", workspace: "", projectRoot: "", source: "invalid-name", rejected: envAgent };
    }
  }

  return { agent: "", workspace: "", projectRoot: "", source: "no-workspace" };
}

/**
 * Parse `AGENTBUS_API_KEY` from an env file (handles optional `export ` and
 * matching single/double quotes).
 */
export function parseEnvApiKey(text) {
  for (const rawLine of String(text ?? "").split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    const match = line.match(/^(?:export\s+)?AGENTBUS_API_KEY\s*=\s*(.+)$/);
    if (!match) continue;
    let value = match[1].trim();
    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    } else {
      const commentIdx = value.indexOf(" #");
      if (commentIdx !== -1) value = value.slice(0, commentIdx).trim();
    }
    if (value) return value;
  }
  return "";
}

/**
 * Resolve the credential for `agent`: the agent's own bound key file wins over
 * an ambient `AGENTBUS_API_KEY` env var.
 */
export function resolveKey(agent, env = process.env) {
  if (!isValidAgentName(agent)) {
    return { key: "", source: "invalid-agent", keyPath: "" };
  }
  const keyPath = join(getConfigDir(env), "keys", `${agent}.env`);
  try {
    const text = readFileSync(keyPath, "utf8");
    const key = parseEnvApiKey(text);
    if (key) return { key, source: "keyfile", keyPath };
  } catch {
    /* bound key file absent or unreadable */
  }
  const fromEnv = String(env.AGENTBUS_API_KEY || "").trim();
  if (fromEnv) return { key: fromEnv, source: "env", keyPath };
  return { key: "", source: "none", keyPath };
}

/**
 * Verify that `whoami --json` reports a session key bound to `agent` (never an
 * operator `full` or `admin` key). Parity with agentbus-omo-plugin R15.
 */
export function keyBindingVerdict(value, code, agent) {
  if (code !== 0) {
    return { ok: false, unknown: true, detail: `whoami exited ${code}` };
  }
  if (!value || typeof value !== "object") {
    return { ok: false, unknown: true, detail: "whoami returned unparseable output" };
  }
  const key = value.key;
  const bound = key && typeof key === "object" ? key.bound_agents : undefined;
  const scope = key && typeof key === "object" ? key.scope : undefined;
  if (!Array.isArray(bound) || !bound.includes(agent)) {
    return { ok: false, unknown: false, detail: `the credential is not bound to ${agent}` };
  }
  if (scope === "full" || scope === "admin") {
    return {
      ok: false,
      unknown: false,
      detail: `the credential has ${String(scope)} scope, not a session key`,
    };
  }
  return { ok: true, unknown: false, detail: "" };
}

function bindingCacheKey(agent, key) {
  return createHash("sha256").update(`${agent}\0${key}`).digest("hex").slice(0, 32);
}

function readBindingCache(cacheFile) {
  try {
    const parsed = JSON.parse(readFileSync(cacheFile, "utf8"));
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function writeBindingCache(cacheFile, data) {
  try {
    mkdirSync(dirname(cacheFile), { recursive: true, mode: 0o700 });
    const tmp = `${cacheFile}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
    writeFileSync(tmp, JSON.stringify(data), { mode: 0o600 });
    renameSync(tmp, cacheFile);
  } catch {
    /* cache write is best-effort */
  }
}

/**
 * Verify the credential binding via `agentbus whoami --json`, caching
 * definitive verdicts by `(agent, sha256(key))` so hooks stay fast while key
 * rotations invalidate immediately.
 */
export async function verifyKeyBinding(agent, key, options = {}) {
  const {
    workspace = "",
    env = process.env,
    stateDir = "",
    run = runBin,
    fetchImpl = globalThis.fetch,
    now = Date.now(),
  } = options;

  const ttlMs = Number(env.AGENTBUS_AGY_BINDING_CACHE_MS || DEFAULT_BINDING_CACHE_MS);
  const cacheFile = stateDir ? join(stateDir, "binding-cache.json") : "";
  const cacheId = bindingCacheKey(agent, key);

  if (cacheFile && ttlMs > 0) {
    const cache = readBindingCache(cacheFile);
    const hit = cache[cacheId];
    if (hit && typeof hit.at === "number" && now - hit.at < ttlMs && hit.unknown === false) {
      return { ok: Boolean(hit.ok), unknown: false, detail: String(hit.detail || ""), cached: true };
    }
  }

  let verdict;
  if (useNativeHttp(env, run)) {
    const res = await apiWhoami(agent, key, {
      env,
      stateDir: stateDir || undefined,
      fetchImpl,
      timeoutMs: 8_000,
    });
    if (res.renamed) {
      verdict = {
        ok: false,
        unknown: false,
        detail: res.renamed.message,
      };
    } else if (res.status === 401 || res.status === 403 || res.status === 410) {
      verdict = {
        ok: false,
        unknown: false,
        detail: `credential rejected by /v1/whoami (HTTP ${res.status})`,
      };
    } else if (!res.ok) {
      verdict = {
        ok: false,
        unknown: true,
        detail: res.status ? `whoami HTTP ${res.status}` : res.circuitOpen ? "whoami circuit open (offline)" : "whoami unreachable",
      };
    } else {
      verdict = keyBindingVerdict(res.body, 0, agent);
    }
  } else {
    const res = await run(getCliBin(env), ["whoami", "--json"], {
      env,
      extraEnv: { AGENTBUS_AGENT: agent, AGENTBUS_API_KEY: key },
      cwd: workspace || undefined,
      timeoutMs: 8_000,
    });
    verdict = keyBindingVerdict(tryParseJson(res.stdout), res.code, agent);
  }

  if (cacheFile && ttlMs > 0 && !verdict.unknown) {
    const cache = readBindingCache(cacheFile);
    // Prune stale entries to keep the file tiny.
    for (const [k, v] of Object.entries(cache)) {
      if (!v || typeof v.at !== "number" || now - v.at >= ttlMs) delete cache[k];
    }
    cache[cacheId] = { ok: verdict.ok, unknown: false, detail: verdict.detail, at: now };
    writeBindingCache(cacheFile, cache);
  }

  return { ...verdict, cached: false };
}
