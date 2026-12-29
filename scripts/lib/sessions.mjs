/**
 * Cross-process session registry, per-conversation one-time notices,
 * watcher lock management (with stale-PID takeover), and `watch-check`
 * coordination with other harnesses (Claude Code, omo).
 */
import { createHash } from "node:crypto";
import { mkdirSync, readdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { link, mkdir, readFile, unlink, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { useNativeHttp } from "./api.mjs";
import { getCliBin, getConfigDir, oneline, runBin, tryParseJson } from "./env.mjs";

export const SESSION_TTL_MS = 24 * 60 * 60 * 1000;

function safeId(value) {
  return encodeURIComponent(String(value || "default")).slice(0, 128);
}

function readJsonObj(file) {
  try {
    const parsed = JSON.parse(readFileSync(file, "utf8"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

function writeJsonAtomic(file, obj) {
  try {
    mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
    const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
    writeFileSync(tmp, JSON.stringify(obj, null, 2), { mode: 0o600 });
    renameSync(tmp, file);
    return true;
  } catch {
    return false;
  }
}

export function sessionsFilePath(stateDir) {
  return join(stateDir, "sessions.json");
}

/**
 * Record the latest active top-level Antigravity conversation for an agent so
 * the Antigravity App SSE sidecar knows where to deliver wakes via `agentapi`.
 */
export function registerSession(stateDir, entry) {
  const { agent, workspace, conversationId, now = Date.now() } = entry;
  if (!stateDir || !agent || !conversationId) return false;
  const file = sessionsFilePath(stateDir);
  const data = readJsonObj(file);
  data[agent] = {
    agent,
    workspace: workspace || "",
    conversationId,
    updatedAt: now,
  };
  return writeJsonAtomic(file, data);
}

/**
 * Return active session records within `maxAgeMs` (default 24h).
 */
export function listActiveSessions(stateDir, options = {}) {
  const { maxAgeMs = SESSION_TTL_MS, now = Date.now() } = options;
  if (!stateDir) return [];
  const data = readJsonObj(sessionsFilePath(stateDir));
  const active = [];
  for (const [agent, rec] of Object.entries(data)) {
    if (!rec || typeof rec !== "object") continue;
    if (typeof rec.conversationId !== "string" || !rec.conversationId) continue;
    if (typeof rec.updatedAt !== "number" || now - rec.updatedAt > maxAgeMs) continue;
    active.push({
      agent,
      workspace: typeof rec.workspace === "string" ? rec.workspace : "",
      conversationId: rec.conversationId,
      updatedAt: rec.updatedAt,
    });
  }
  return active;
}

export function getRegisteredSession(stateDir, agent) {
  if (!stateDir || !agent) return null;
  const data = readJsonObj(sessionsFilePath(stateDir));
  const rec = data[agent];
  return rec && typeof rec === "object" ? rec : null;
}

function sessionFlagsPath(stateDir, conversationId) {
  return join(stateDir, `session-${safeId(conversationId)}.json`);
}

/**
 * Queue a one-time notice for `conversationId` keyed by `key` so a hook that
 * cannot display warnings directly (e.g. `PreToolUse` allow) surfaces it once
 * on the next `PreInvocation`.
 */
export function queueOnceNotice(stateDir, conversationId, key, message) {
  if (!stateDir || !conversationId || !key || !message) return false;
  const file = sessionFlagsPath(stateDir, conversationId);
  const data = readJsonObj(file);
  const shown = data.shown && typeof data.shown === "object" ? data.shown : {};
  if (shown[key]) return false;
  const queued = Array.isArray(data.queued) ? data.queued : [];
  if (queued.some((q) => q && q.key === key)) return false;
  queued.push({ key, message });
  data.shown = shown;
  data.queued = queued;
  return writeJsonAtomic(file, data);
}

/**
 * Return true if `key` has already been marked shown for `conversationId`.
 */
export function hasOnceFlag(stateDir, conversationId, key) {
  if (!stateDir || !conversationId || !key) return false;
  const data = readJsonObj(sessionFlagsPath(stateDir, conversationId));
  return Boolean(data.shown && typeof data.shown === "object" && data.shown[key]);
}

/**
 * Return true if `key` has not yet been marked shown for `conversationId`,
 * marking it shown atomically.
 */
export function markOnceFlag(stateDir, conversationId, key) {
  if (!stateDir || !conversationId || !key) return true;
  const file = sessionFlagsPath(stateDir, conversationId);
  const data = readJsonObj(file);
  const shown = data.shown && typeof data.shown === "object" ? data.shown : {};
  if (shown[key]) return false;
  shown[key] = true;
  data.shown = shown;
  writeJsonAtomic(file, data);
  return true;
}

/**
 * Drain all queued one-time notices for `conversationId` and mark them shown.
 */
export function drainQueuedNotices(stateDir, conversationId) {
  if (!stateDir || !conversationId) return [];
  const file = sessionFlagsPath(stateDir, conversationId);
  const data = readJsonObj(file);
  const queued = Array.isArray(data.queued) ? data.queued : [];
  if (queued.length === 0) return [];
  const shown = data.shown && typeof data.shown === "object" ? data.shown : {};
  const messages = [];
  for (const item of queued) {
    if (!item || typeof item.key !== "string" || typeof item.message !== "string") continue;
    if (!shown[item.key]) {
      shown[item.key] = true;
      messages.push(item.message);
    }
  }
  data.shown = shown;
  data.queued = [];
  writeJsonAtomic(file, data);
  return messages;
}

/**
 * Mark that `SessionStart` just injected catch-up for `conversationId`, so the
 * immediate Turn-1 `PreInvocation (invocationNum=0)` does not double-inject
 * the exact same unread list milliseconds later.
 */
export function markSessionStartHandled(stateDir, conversationId, catchUpText = "") {
  if (!stateDir || !conversationId) return false;
  const file = sessionFlagsPath(stateDir, conversationId);
  const data = readJsonObj(file);
  data.skipNextPending = true;
  if (catchUpText) {
    data.lastCatchUpAt = Date.now();
  }
  return writeJsonAtomic(file, data);
}

/**
 * Consume the one-shot `skipNextPending` flag set by `SessionStart`.
 * Returns true if the Turn-1 `PreInvocation` should skip redundant `pending`.
 */
export function consumeSkipNextPending(stateDir, conversationId) {
  if (!stateDir || !conversationId) return false;
  const file = sessionFlagsPath(stateDir, conversationId);
  const data = readJsonObj(file);
  if (!data.skipNextPending) return false;
  data.skipNextPending = false;
  writeJsonAtomic(file, data);
  return true;
}

/**
 * Deduplicate `PreInvocation` pending notices across turns so identical unread
 * text (e.g. unacked setup notifications) is not re-injected into the trajectory
 * on every user prompt. Clearing when `pendingText` is empty allows future mail
 * to inject cleanly.
 */
export function shouldInjectPending(stateDir, conversationId, pendingText) {
  const normalized = String(pendingText ?? "").trim();
  if (!stateDir || !conversationId) return Boolean(normalized);
  const file = sessionFlagsPath(stateDir, conversationId);
  const data = readJsonObj(file);
  if (!normalized) {
    if (data.lastPendingHash) {
      data.lastPendingHash = "";
      writeJsonAtomic(file, data);
    }
    return false;
  }
  const hash = createHash("sha256").update(normalized).digest("hex").slice(0, 24);
  if (data.lastPendingHash === hash) return false;
  data.lastPendingHash = hash;
  writeJsonAtomic(file, data);
  return true;
}

/** Unified watcher lock shared across `sidecar-wake.mjs` and `watch-once.mjs`. */
export function watcherLockPath(stateDir, agent) {
  return join(stateDir, `watch-${encodeURIComponent(agent)}.lock`);
}

export function watcherMetaPath(stateDir, agent) {
  return join(stateDir, `watcher-meta-${encodeURIComponent(agent)}.json`);
}

export function writeWatcherMeta(stateDir, agent, meta) {
  if (!stateDir || !agent) return false;
  return writeJsonAtomic(watcherMetaPath(stateDir, agent), {
    pid: process.pid,
    agent,
    ...meta,
    updatedAt: Date.now(),
  });
}

export function readWatcherMeta(stateDir, agent) {
  if (!stateDir || !agent) return null;
  const data = readJsonObj(watcherMetaPath(stateDir, agent));
  return data.pid ? data : null;
}

export function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err !== null && typeof err === "object" && err.code === "EPERM";
  }
}

export function inspectWatcherLock(lockPath) {
  try {
    const pid = Number.parseInt(readFileSync(lockPath, "utf8").trim(), 10);
    if (Number.isInteger(pid) && pid > 0 && pidAlive(pid)) {
      return { held: true, pid };
    }
    return { held: false, stalePid: Number.isInteger(pid) ? pid : 0 };
  } catch {
    return { held: false };
  }
}

async function createExclusivePidLink(path) {
  const tmp = `${path}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  await writeFile(tmp, `${process.pid}\n`, { mode: 0o600, flag: "wx" });
  try {
    await link(tmp, path);
    return true;
  } catch (err) {
    if (err && err.code === "EEXIST") return false;
    throw err;
  } finally {
    await unlink(tmp).catch(() => {});
  }
}

async function readPidAsync(path) {
  try {
    return Number.parseInt((await readFile(path, "utf8")).trim(), 10) || 0;
  } catch {
    return undefined;
  }
}

/**
 * Acquire exclusive PID watcher lock using atomic link-from-temp with stale-PID
 * cleanup. Returns `undefined` when acquired, or the live holder PID if busy.
 */
export async function acquireWatcherLock(lockPath, log) {
  await mkdir(dirname(lockPath), { recursive: true, mode: 0o700 });
  const guard = `${lockPath}.takeover`;
  let holder = 0;
  for (let attempt = 0; attempt < 40; attempt++) {
    if (await createExclusivePidLink(lockPath)) return undefined;
    holder = await readPidAsync(lockPath);
    if (holder === undefined) continue;
    if (holder === process.pid) return undefined;
    if (holder && pidAlive(holder)) return holder;
    if (await createExclusivePidLink(guard)) {
      try {
        const now = await readPidAsync(lockPath);
        if (now === holder && !(now && pidAlive(now))) {
          await log?.(`removing stale watcher lock ${lockPath} (pid ${holder || "unreadable"} is dead)`);
          await unlink(lockPath).catch(() => {});
        }
      } finally {
        await unlink(guard).catch(() => {});
      }
      continue;
    }
    const guardPid = await readPidAsync(guard);
    if (guardPid !== undefined && !(guardPid && pidAlive(guardPid))) {
      await unlink(guard).catch(() => {});
    } else {
      await new Promise((r) => setTimeout(r, 25));
    }
  }
  return holder ?? 0;
}

export async function releaseWatcherLock(lockPath) {
  try {
    const holder = Number.parseInt((await readFile(lockPath, "utf8")).trim(), 10);
    if (holder === process.pid) await unlink(lockPath);
  } catch {
    /* already gone */
  }
}

const MONITOR_UUID_RE =
  /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.json\.pid$/;

/**
 * Fast local filesystem scan for external live watchers (`omo` and Claude Code
 * session monitors) matching `agentbus watch-check` in < 1ms with zero Python
 * subprocess overhead.
 */
export function scanLocalExternalWatchers(agent, env = process.env) {
  const cfgDir = getConfigDir(env);
  const holders = [];

  // 1. omo lock: ~/.config/agentbus/omo-watch-<agent>.lock
  const omoLock = join(cfgDir, `omo-watch-${agent}.lock`);
  const omo = inspectWatcherLock(omoLock);
  if (omo.held) {
    holders.push(`omo (pid ${omo.pid})`);
  }

  // 2. Claude Code session monitor PIDs: ~/.config/agentbus/watchers/<agent>-monitor-<agent>-<uuid>.json.pid
  const watchersDir = join(cfgDir, "watchers");
  try {
    const prefix = `${agent}-monitor-${agent}-`;
    for (const name of readdirSync(watchersDir)) {
      if (!name.startsWith(prefix) || !MONITOR_UUID_RE.test(name)) continue;
      const info = inspectWatcherLock(join(watchersDir, name));
      if (info.held) {
        holders.push(`session_monitor (pid ${info.pid})`);
      }
    }
  } catch {
    /* watchers dir absent or unreadable */
  }

  return holders.length > 0
    ? { held: true, summary: holders.join(", "), code: 4 }
    : { held: false, summary: "", code: 0 };
}

/**
 * Determine whether another live session (Claude Code monitor or omo) already
 * owns the wake stream for `agent`. Uses the <1ms local lock scan in production,
 * falling back to `agentbus watch-check` when `AGENTBUS_BIN` or `run` is overridden.
 */
export async function checkExternalWatcher(agent, key, options = {}) {
  const { workspace = "", env = process.env, run = runBin } = options;

  if (useNativeHttp(env, run)) {
    return scanLocalExternalWatchers(agent, env);
  }

  const res = await run(getCliBin(env), ["watch-check", "--json", "--agent", agent], {
    env,
    extraEnv: { AGENTBUS_AGENT: agent, AGENTBUS_API_KEY: key },
    cwd: workspace || undefined,
    timeoutMs: 6_000,
  });

  if (res.code !== 4) {
    return { held: false, summary: "", code: res.code };
  }

  const parsed = tryParseJson(res.stdout);
  if (parsed && typeof parsed === "object" && Array.isArray(parsed.holders)) {
    const liveSessionHolders = parsed.holders.filter(
      (h) => h && (h.kind === "omo" || h.kind === "session_monitor"),
    );
    if (liveSessionHolders.length === 0) {
      return { held: false, summary: "", code: res.code };
    }
    const summary = liveSessionHolders
      .map((h) => `${h.kind}${h.path ? ` (${h.path})` : ""}`)
      .join(", ");
    return { held: true, summary, code: res.code };
  }

  // Fallback for older text-only `watch-check` exit 4.
  const text = oneline(res.stdout || "", 200);
  return { held: true, summary: text || "another live session", code: res.code };
}
