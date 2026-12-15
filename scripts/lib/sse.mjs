/**
 * SSE framing, jittered reconnect backoff, and idle-deadline enforcement.
 * Parity with opencode-agentbus and agentbus-omo-plugin.
 */

// Server keepalive is 20s. Three missed keepalives mark the link dead so a quiet
// healthy stream never trips, while a silent half-open TCP drop is recovered.
export const STREAM_KEEPALIVE_MS = 20_000;
export const STREAM_IDLE_DEADLINE_MS = 3 * STREAM_KEEPALIVE_MS;
export const STREAM_CONNECT_TIMEOUT_MS = 20_000;
export const STREAM_RECONCILE_MS = 60_000;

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
