/**
 * SSE framing, persisted jittered reconnect backoff, healthy-stream reset,
 * rename detection, and idle-deadline enforcement.
 * Full resilience parity with `agentbus_client/watch.py` (`_watch_common.py`,
 * `_watch_state.py`, `_renamed.py`).
 */
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

// Server keepalive is 20s. Three missed keepalives mark the link dead so a quiet
// healthy stream never trips, while a silent half-open TCP drop is recovered.
export const STREAM_KEEPALIVE_MS = 20_000;
export const STREAM_IDLE_DEADLINE_MS = 3 * STREAM_KEEPALIVE_MS;
export const STREAM_CONNECT_TIMEOUT_MS = 20_000;
// A stream must stay open this long before resetting the reconnect backoff
// ladder; prevents accept-then-drop proxies from causing a 1s reconnect storm
// (agentbus_client issuedb #27).
export const STREAM_HEALTHY_MS = 30_000;
export const STREAM_RECONCILE_MS = 60_000;

// Exact reconnect ladder from agentbus_client/watch.py (in milliseconds).
export const RECONNECT_BACKOFF_MS = [1_000, 2_000, 5_000, 10_000, 30_000, 60_000];
// Persisted failure counts older than 15 minutes reset to 0 on reload.
export const FAILURES_TTL_MS = 900_000;

/**
 * Parse one SSE frame (the text block delimited by `\n\n`, tolerating `\r\n`).
 */
export function parseSseFrame(frame) {
  const normalized = String(frame ?? "").replace(/\r\n/g, "\n");
  if (normalized.startsWith(":")) {
    return { comment: true, id: "", event: "", data: "", raw: normalized };
  }
  let id = "";
  let event = "";
  const dataLines = [];
  for (const line of normalized.split("\n")) {
    if (line.startsWith(":")) continue;
    if (line.startsWith("id:")) id = line.slice(3).trim();
    else if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("data:")) {
      const rest = line.slice(5);
      dataLines.push(rest.startsWith(" ") ? rest.slice(1) : rest);
    }
  }
  return { comment: false, id, event, data: dataLines.join("\n"), raw: normalized };
}

/** Parse JSON SSE `data:` payload, returning null on invalid JSON. */
export function parseSseData(raw) {
  try {
    const parsed = JSON.parse(raw);
    return parsed !== null && typeof parsed === "object" ? parsed : null;
  } catch {
    return null;
  }
}

/** Jittered backoff (+/-15%) so concurrent hosts never reconnect in lockstep. */
export function jitterDelay(backoff, random = Math.random) {
  return backoff * (0.85 + random() * 0.3);
}

/**
 * Compute jittered delay (ms) for the given consecutive failure index on the
 * `(1, 2, 5, 10, 30, 60)`s reconnect ladder.
 */
export function backoffDelayFor(failures, random = Math.random, ladder = RECONNECT_BACKOFF_MS) {
  const idx = Math.min(Math.max(0, Number(failures) || 0), ladder.length - 1);
  return Math.max(0, jitterDelay(ladder[idx], random));
}

export function watcherBackoffPath(stateDir, agent) {
  return join(stateDir, `watcher-backoff-${agent}.json`);
}

/**
 * Load persisted reconnect backoff state (SEV-1 fix #6: survives process
 * restarts during outages so supervisors do not reset to 1Hz reconnects).
 */
export function loadWatcherBackoff(stateDir, agent, now = Date.now(), ttlMs = FAILURES_TTL_MS) {
  if (!stateDir || !agent) return { failures: 0, lastFailureAt: 0 };
  try {
    const parsed = JSON.parse(readFileSync(watcherBackoffPath(stateDir, agent), "utf8"));
    const failures = Number(parsed?.failures || 0);
    const lastFailureAt = Number(parsed?.lastFailureAt || 0);
    if (
      Number.isFinite(failures) &&
      failures > 0 &&
      Number.isFinite(lastFailureAt) &&
      lastFailureAt > 0 &&
      now - lastFailureAt < ttlMs
    ) {
      return { failures: Math.floor(failures), lastFailureAt };
    }
  } catch {
    /* missing or corrupt -> start at step 0 */
  }
  return { failures: 0, lastFailureAt: 0 };
}

/** Persist reconnect backoff state atomically (fail-soft). */
export function saveWatcherBackoff(stateDir, agent, state) {
  if (!stateDir || !agent) return;
  try {
    const file = watcherBackoffPath(stateDir, agent);
    mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
    const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
    writeFileSync(
      tmp,
      JSON.stringify({
        failures: Math.max(0, Math.floor(Number(state?.failures || 0))),
        lastFailureAt: Number(state?.lastFailureAt || 0),
      }),
      { mode: 0o600 },
    );
    renameSync(tmp, file);
  } catch {
    /* a watcher must never die because it could not checkpoint backoff */
  }
}

/**
 * Detect `HTTP 409` `agent_renamed` response (parity with `_renamed.py`).
 * Returns `{ previousName, currentName, message }` or `null`.
 */
export function detectRenamedResponse(status, body) {
  if (status !== 409 || !body || typeof body !== "object") return null;
  if (body.code !== "agent_renamed") return null;
  const previousName = typeof body.previous_name === "string" ? body.previous_name : "";
  const currentName = typeof body.current_name === "string" ? body.current_name : "";
  if (!previousName || !currentName) return null;
  return {
    previousName,
    currentName,
    message:
      `AGENT RENAMED: agent '${previousName}' was renamed to '${currentName}'. ` +
      `Run \`agentbus rename ${currentName} --agent ${previousName}\` to update local wiring.`,
  };
}

/** Race a stream read against the idle deadline; invoke `onExpire` on timeout. */
export function withIdleDeadline(promise, onExpire, deadlineMs = STREAM_IDLE_DEADLINE_MS) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      try {
        onExpire();
      } catch {
        /* best effort cleanup */
      }
      reject(
        new Error(
          `no data for ${deadlineMs / 1000}s though keepalives arrive every ${STREAM_KEEPALIVE_MS / 1000}s — treating link as dead`,
        ),
      );
    }, deadlineMs);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (err) => {
        clearTimeout(timer);
        reject(err);
      },
    );
  });
}
