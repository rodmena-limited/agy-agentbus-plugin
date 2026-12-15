/**
 * Resilient native Node.js HTTP fast client for AgentBus REST read/verify endpoints.
 *
 * Combines ~5-9x lower latency than spawning Python `agentbus` subprocesses on
 * every hook/wake with full `agentbus_client` (`client/resilience.py`) parity:
 *   - Exponential retry with +/-20% jitter ONLY on transient failures
 *     (transport/DNS/timeout/5xx), NEVER on definitive 4xx (400/401/403/404/409/410/422/429).
 *   - Outer caller deadline budget + immediate cancellation on AbortSignal.
 *   - Cross-process persisted circuit breaker (`circuit-breaker.json`, default
 *     5 post-retry failures -> 30s cooldown -> 2 half-open successes) so offline
 *     commutes / Tube disconnects fail fast in <5ms instead of stalling hooks.
 *   - Automatic `liveness_challenge` capture -> `X-AgentBus-Pong` header echo
 *     (in-memory + short-lived disk handoff across hooks) so `agy` stays `responsive`.
 *   - Honors `AGENTBUS_SDK_RESILIENCE=0`, `AGENTBUS_SDK_MAX_RETRIES`,
 *     `AGENTBUS_SDK_CB_FAILURE_LIMIT`, `AGENTBUS_SDK_CB_SUCCESS_LIMIT`,
 *     `AGENTBUS_SDK_CB_COOLDOWN`, and `AGENTBUS_AGY_FORCE_CLI=1`.
 */
import { mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import {
  clip,
  getBaseUrl,
  getCliBin,
  getStateDir,
  redact,
  runBin,
  tryParseJson,
} from "./env.mjs";
import { detectRenamedResponse } from "./sse.mjs";
import { parseInboxRows } from "./wake.mjs";

const CHALLENGE_TTL_MS = 300_000;
const DEFAULT_MAX_RETRIES = 2;
const DEFAULT_MIN_DELAY_MS = 250;
const DEFAULT_MAX_DELAY_MS = 4_000;
const DEFAULT_CB_FAILURE_LIMIT = 5;
const DEFAULT_CB_SUCCESS_LIMIT = 2;
const DEFAULT_CB_COOLDOWN_SEC = 30;

const pendingChallenges = new Map();
const memoryBreakers = new Map();

export function useNativeHttp(env = process.env, run = runBin) {
  if (run !== runBin) return false;
  if (env.AGENTBUS_AGY_FORCE_CLI === "1") return false;
  if (env.AGENTBUS_BIN && env.AGENTBUS_BIN.trim() !== "" && env.AGENTBUS_BIN.trim() !== "agentbus") {
    return false;
  }
  return typeof globalThis.fetch === "function";
}

function envPositiveInt(env, name, fallback, min = 1) {
  const raw = env?.[name];
  if (raw === undefined || raw === null || String(raw).trim() === "") return fallback;
  const parsed = Number.parseInt(String(raw).trim(), 10);
  if (!Number.isFinite(parsed) || parsed < min) return fallback;
  return parsed;
}

function envPositiveFloat(env, name, fallback, min = 0.001) {
  const raw = env?.[name];
  if (raw === undefined || raw === null || String(raw).trim() === "") return fallback;
  const parsed = Number.parseFloat(String(raw).trim());
  if (!Number.isFinite(parsed) || parsed < min) return fallback;
  return parsed;
}

export function isTransientStatus(status) {
  return status === 0 || (status >= 500 && status <= 599);
}

// ------------------------------------------------------------------ liveness challenge

function challengeFilePath(stateDir, agent) {
  return join(stateDir, `challenge-${agent}.json`);
}

function takeChallenge(agent, stateDir, now = Date.now()) {
  const mem = pendingChallenges.get(agent);
  if (mem) {
    pendingChallenges.delete(agent);
    if (stateDir) {
      try {
        unlinkSync(challengeFilePath(stateDir, agent));
      } catch {
        /* best effort */
      }
    }
    if (now - mem.at < CHALLENGE_TTL_MS) return mem.value;
  }
  if (!stateDir) return "";
  try {
    const file = challengeFilePath(stateDir, agent);
    const parsed = JSON.parse(readFileSync(file, "utf8"));
    try {
      unlinkSync(file);
    } catch {
      /* best effort */
    }
    if (
      parsed &&
      typeof parsed.challenge === "string" &&
      parsed.challenge &&
      typeof parsed.at === "number" &&
      now - parsed.at < CHALLENGE_TTL_MS
    ) {
      return parsed.challenge;
    }
  } catch {
    /* absent or unreadable */
  }
  return "";
}

function captureChallenge(agent, body, stateDir, now = Date.now()) {
  if (
    body &&
    typeof body === "object" &&
    typeof body.liveness_challenge === "string" &&
    body.liveness_challenge
  ) {
    pendingChallenges.set(agent, { value: body.liveness_challenge, at: now });
    if (stateDir) {
      try {
        const file = challengeFilePath(stateDir, agent);
        mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
        const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
        writeFileSync(tmp, JSON.stringify({ challenge: body.liveness_challenge, at: now }), {
          mode: 0o600,
        });
        renameSync(tmp, file);
      } catch {
        /* best effort */
      }
    }
  }
}

function buildHeaders(agent, key, stateDir, now = Date.now()) {
  const headers = {
    Authorization: `Bearer ${key}`,
    "X-AgentBus-Agent": agent,
    Accept: "application/json",
  };
  const challenge = takeChallenge(agent, stateDir, now);
  if (challenge) {
    headers["X-AgentBus-Pong"] = challenge;
  }
  return headers;
}

// ------------------------------------------------------------------ circuit breaker

export function circuitBreakerPath(stateDir) {
  return join(stateDir, "circuit-breaker.json");
}

function defaultBreakerEntry() {
  return { state: "closed", failures: 0, halfOpenSuccesses: 0, openedAt: 0, updatedAt: 0 };
}

function readBreakerStore(stateDir) {
  if (!stateDir) return null;
  try {
    const parsed = JSON.parse(readFileSync(circuitBreakerPath(stateDir), "utf8"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return null;
  }
}

function writeBreakerStore(stateDir, store) {
  if (!stateDir) return;
  try {
    const file = circuitBreakerPath(stateDir);
    mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
    const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
    writeFileSync(tmp, JSON.stringify(store), { mode: 0o600 });
    renameSync(tmp, file);
  } catch {
    /* circuit breaker persistence is fail-soft */
  }
}

function getBreakerEntry(stateDir, baseUrl) {
  if (stateDir) {
    const store = readBreakerStore(stateDir);
    const entry = store?.[baseUrl];
    if (entry && typeof entry === "object") {
      return {
        state: entry.state === "open" || entry.state === "half_open" ? entry.state : "closed",
        failures: Number(entry.failures || 0),
        halfOpenSuccesses: Number(entry.halfOpenSuccesses || 0),
        openedAt: Number(entry.openedAt || 0),
        updatedAt: Number(entry.updatedAt || 0),
      };
    }
    return defaultBreakerEntry();
  }
  return memoryBreakers.get(baseUrl) || defaultBreakerEntry();
}

function setBreakerEntry(stateDir, baseUrl, entry) {
  if (stateDir) {
    const store = readBreakerStore(stateDir) || {};
    store[baseUrl] = entry;
    writeBreakerStore(stateDir, store);
  } else {
    memoryBreakers.set(baseUrl, entry);
  }
}

export function resetCircuitBreaker(stateDir, baseUrl) {
  if (stateDir) {
    if (!baseUrl) {
      try {
        unlinkSync(circuitBreakerPath(stateDir));
      } catch {
        /* absent */
      }
      return;
    }
    const store = readBreakerStore(stateDir);
    if (store && baseUrl in store) {
      delete store[baseUrl];
      writeBreakerStore(stateDir, store);
    }
  } else if (baseUrl) {
    memoryBreakers.delete(baseUrl);
  } else {
    memoryBreakers.clear();
  }
}

function cbConfig(env) {
  return {
    failureLimit: envPositiveInt(env, "AGENTBUS_SDK_CB_FAILURE_LIMIT", DEFAULT_CB_FAILURE_LIMIT, 1),
    successLimit: envPositiveInt(env, "AGENTBUS_SDK_CB_SUCCESS_LIMIT", DEFAULT_CB_SUCCESS_LIMIT, 1),
    cooldownMs: Math.round(
      envPositiveFloat(env, "AGENTBUS_SDK_CB_COOLDOWN", DEFAULT_CB_COOLDOWN_SEC, 0.01) * 1000,
    ),
  };
}

/**
 * Inspect circuit breaker before issuing a request.
 * Returns `{ allowed: true, halfOpen }` or `{ allowed: false, remainingMs }`.
 */
export function checkCircuitBreaker(stateDir, baseUrl, env = process.env, now = Date.now()) {
  const entry = getBreakerEntry(stateDir, baseUrl);
  if (entry.state !== "open") {
    return { allowed: true, halfOpen: entry.state === "half_open" };
  }
  const { cooldownMs } = cbConfig(env);
  const elapsed = now - entry.openedAt;
  if (elapsed < cooldownMs) {
    return { allowed: false, remainingMs: Math.max(0, cooldownMs - elapsed) };
  }
  // Cooldown elapsed: transition to half_open to allow probe calls.
  setBreakerEntry(stateDir, baseUrl, {
    ...entry,
    state: "half_open",
    halfOpenSuccesses: 0,
    updatedAt: now,
  });
  return { allowed: true, halfOpen: true };
}

/**
 * Record post-retry outcome on the circuit breaker.
 * Zero disk writes on the steady-state healthy closed path (`failures === 0`).
 */
export function recordCircuitOutcome(
  stateDir,
  baseUrl,
  transientFailure,
  env = process.env,
  now = Date.now(),
) {
  const entry = getBreakerEntry(stateDir, baseUrl);
  const { failureLimit, successLimit } = cbConfig(env);

  if (!transientFailure) {
    if (entry.state === "closed" && entry.failures === 0) {
      return; // hot path: zero disk writes when already clean closed
    }
    if (entry.state === "half_open") {
      const nextSucc = entry.halfOpenSuccesses + 1;
      if (nextSucc >= successLimit) {
        setBreakerEntry(stateDir, baseUrl, {
          state: "closed",
          failures: 0,
          halfOpenSuccesses: 0,
          openedAt: 0,
          updatedAt: now,
        });
      } else {
        setBreakerEntry(stateDir, baseUrl, {
          ...entry,
          halfOpenSuccesses: nextSucc,
          updatedAt: now,
        });
      }
      return;
    }
    // Closed with prior failures -> reset to clean closed.
    setBreakerEntry(stateDir, baseUrl, {
      state: "closed",
      failures: 0,
      halfOpenSuccesses: 0,
      openedAt: 0,
      updatedAt: now,
    });
    return;
  }

  // Post-retry transient failure:
  if (entry.state === "half_open") {
    setBreakerEntry(stateDir, baseUrl, {
      state: "open",
      failures: failureLimit,
      halfOpenSuccesses: 0,
      openedAt: now,
      updatedAt: now,
    });
    return;
  }

  const nextFailures = entry.failures + 1;
  if (nextFailures >= failureLimit) {
    setBreakerEntry(stateDir, baseUrl, {
      state: "open",
      failures: nextFailures,
      halfOpenSuccesses: 0,
      openedAt: now,
      updatedAt: now,
    });
  } else {
    setBreakerEntry(stateDir, baseUrl, {
      state: "closed",
      failures: nextFailures,
      halfOpenSuccesses: 0,
      openedAt: 0,
      updatedAt: now,
    });
  }
}

// ------------------------------------------------------------------ resilient fetch

function sleepAbortable(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted || ms <= 0) {
      resolve();
      return;
    }
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
}

async function fetchOnce(url, headers, attemptTimeoutMs, fetchImpl, signal) {
  const attemptAc = new AbortController();
  const onParentAbort = () => attemptAc.abort(signal?.reason);
  if (signal?.aborted) {
    return { ok: false, status: 0, text: "aborted", aborted: true };
  }
  signal?.addEventListener("abort", onParentAbort, { once: true });
  const timer = setTimeout(() => attemptAc.abort(new Error("request timeout")), attemptTimeoutMs);
  try {
    const res = await fetchImpl(url, { headers, signal: attemptAc.signal });
    const text = await res.text();
    return { ok: res.ok, status: res.status, text, aborted: false };
  } catch (err) {
    if (signal?.aborted) {
      return { ok: false, status: 0, text: "aborted", aborted: true };
    }
    return { ok: false, status: 0, text: String(err), aborted: false };
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onParentAbort);
  }
}

/**
 * Execute a GET request with `agentbus_client`-parity resilience:
 * circuit breaker (outer) -> retry with jittered exponential backoff (inner) -> fetch.
 */
export async function resilientFetch(url, options = {}) {
  const {
    agent,
    key,
    env = process.env,
    baseUrl = getBaseUrl(env),
    stateDir = getStateDir(env),
    fetchImpl = globalThis.fetch,
    timeoutMs = 8_000,
    maxRetries: callerRetries,
    minDelayMs = DEFAULT_MIN_DELAY_MS,
    maxDelayMs = DEFAULT_MAX_DELAY_MS,
    bypassCircuitBreaker = false,
    signal,
    nowFn = () => Date.now(),
    sleepFn = sleepAbortable,
    randomFn = Math.random,
  } = options;

  const resilienceEnabled = env?.AGENTBUS_SDK_RESILIENCE !== "0";
  const effectiveRetries = resilienceEnabled
    ? callerRetries !== undefined
      ? callerRetries
      : envPositiveInt(env, "AGENTBUS_SDK_MAX_RETRIES", DEFAULT_MAX_RETRIES, 0)
    : 0;

  if (resilienceEnabled && !bypassCircuitBreaker) {
    const gate = checkCircuitBreaker(stateDir, baseUrl, env, nowFn());
    if (!gate.allowed) {
      const sec = Math.ceil(gate.remainingMs / 1000);
      return {
        ok: false,
        status: 0,
        body: null,
        text: `agentbus circuit breaker OPEN (cooldown ${sec}s remaining)`,
        circuitOpen: true,
        attempts: 0,
      };
    }
  }

  const deadlineAt = nowFn() + timeoutMs;
  const perAttemptCap =
    effectiveRetries > 0 ? Math.max(1_500, Math.floor(timeoutMs * 0.65)) : timeoutMs;
  const headers = buildHeaders(agent, key, stateDir, nowFn());

  let last = { ok: false, status: 0, text: "request deadline exceeded", aborted: false };
  let attempts = 0;

  for (let attempt = 0; attempt <= effectiveRetries; attempt++) {
    if (signal?.aborted) {
      return { ok: false, status: 0, body: null, text: "aborted", aborted: true, attempts };
    }
    const remaining = deadlineAt - nowFn();
    if (remaining <= 0) break;

    const attemptTimeout = attempt === effectiveRetries ? remaining : Math.min(perAttemptCap, remaining);
    attempts += 1;
    last = await fetchOnce(url, headers, attemptTimeout, fetchImpl, signal);

    if (last.aborted) {
      return { ok: false, status: 0, body: null, text: "aborted", aborted: true, attempts };
    }

    if (!isTransientStatus(last.status)) {
      const body = tryParseJson(last.text);
      if (last.ok) captureChallenge(agent, body, stateDir, nowFn());
      if (resilienceEnabled && !bypassCircuitBreaker) {
        recordCircuitOutcome(stateDir, baseUrl, false, env, nowFn());
      }
      return {
        ok: last.ok,
        status: last.status,
        body,
        text: last.text,
        attempts,
        renamed: detectRenamedResponse(last.status, body),
      };
    }

    if (attempt < effectiveRetries) {
      const baseDelay = Math.min(minDelayMs * 2 ** attempt, maxDelayMs);
      const delay = Math.round(baseDelay * (0.8 + randomFn() * 0.4));
      const leftAfter = deadlineAt - nowFn();
      if (leftAfter <= delay + 50) break;
      await sleepFn(delay, signal);
    }
  }

  // Post-retry transient failure counts as ONE breaker failure.
  if (resilienceEnabled && !bypassCircuitBreaker && !signal?.aborted) {
    recordCircuitOutcome(stateDir, baseUrl, true, env, nowFn());
  }

  return {
    ok: false,
    status: last.status,
    body: tryParseJson(last.text),
    text: last.text,
    attempts,
    renamed: null,
  };
}

// ------------------------------------------------------------------ public endpoints

export async function apiWhoami(agent, key, options = {}) {
  const env = options.env || process.env;
  const baseUrl = options.baseUrl || getBaseUrl(env);
  return resilientFetch(`${baseUrl}/v1/whoami`, {
    timeoutMs: 8_000,
    ...options,
    agent,
    key,
    env,
    baseUrl,
  });
}

/**
 * Confirm whether a stream auth failure (401/403/410 or SSE `unauthorized`) is
 * a real terminal refusal via REST `/v1/whoami`. Returns `{ status, renamed }`:
 * `status` is 401/403/410/409 when definitively refused/renamed, or `0` if
 * transient/healthy. Bypasses the circuit breaker so a confirmed revocation is
 * never masked by a transient outage.
 */
export async function checkKeyRevokedHttp(agent, key, options = {}) {
  const res = await apiWhoami(agent, key, {
    ...options,
    timeoutMs: options.timeoutMs ?? 15_000,
    maxRetries: options.maxRetries ?? 1,
    bypassCircuitBreaker: true,
  });
  if (res.renamed) return 409;
  if (res.status === 401 || res.status === 403 || res.status === 410) {
    return res.status;
  }
  return 0;
}

export async function apiInbox(agent, key, options = {}) {
  const {
    cursor = 0,
    limit = 50,
    unread = false,
    env = process.env,
    baseUrl = getBaseUrl(env),
    timeoutMs = 10_000,
  } = options;

  const qs = new URLSearchParams({
    cursor: String(cursor),
    limit: String(limit),
  });
  if (unread) qs.set("unread", "true");

  const res = await resilientFetch(`${baseUrl}/v1/inbox?${qs.toString()}`, {
    ...options,
    agent,
    key,
    env,
    baseUrl,
    timeoutMs,
  });

  if (!res.ok) {
    return {
      rows: null,
      status: res.status,
      circuitOpen: Boolean(res.circuitOpen),
      renamed: res.renamed || null,
      error: clip(
        redact(res.status ? `HTTP ${res.status} ${res.text}` : res.text, env),
        160,
      ),
    };
  }

  const messages = Array.isArray(res.body) ? res.body : res.body?.messages;
  const rows = parseInboxRows(messages);
  return {
    rows,
    status: res.status,
    circuitOpen: false,
    renamed: null,
    error: rows === null ? "unparseable /v1/inbox payload" : "",
  };
}

/**
 * Inbox reader matching `evaluateWake`/`seedWakeCursor`'s `(agent, argv)` contract:
 * uses resilient native Node `fetch` (`GET /v1/inbox`) in production for ~5x lower
 * latency, and falls back cleanly to `agentbus` CLI when `AGENTBUS_BIN`,
 * `AGENTBUS_AGY_FORCE_CLI=1`, or a custom `run` stub is provided.
 */
export function makeFastInboxReader(agent, key, options = {}) {
  const {
    workspace = "",
    env = process.env,
    run = runBin,
    baseUrl = getBaseUrl(env),
    stateDir = getStateDir(env),
    fetchImpl = globalThis.fetch,
    timeoutMs = 10_000,
    maxRetries,
    signal,
  } = options;

  const native = useNativeHttp(env, run);

  return async (_who, argv, callTimeoutMs = timeoutMs) => {
    if (native) {
      const curIdx = argv.indexOf("--cursor");
      const limIdx = argv.indexOf("--limit");
      const cursor = curIdx !== -1 ? Number(argv[curIdx + 1] || "0") : 0;
      const limit = limIdx !== -1 ? Number(argv[limIdx + 1] || "50") : 50;
      const unread = argv.includes("--unread");
      const res = await apiInbox(agent, key, {
        cursor,
        limit,
        unread,
        env,
        baseUrl,
        stateDir,
        fetchImpl,
        timeoutMs: callTimeoutMs,
        maxRetries,
        signal,
      });
      return { rows: res.rows, error: res.error, status: res.status, renamed: res.renamed };
    }

    const res = await run(getCliBin(env), argv, {
      env,
      extraEnv: { AGENTBUS_AGENT: agent, AGENTBUS_API_KEY: key },
      cwd: workspace || undefined,
      timeoutMs: callTimeoutMs,
    });
    return {
      rows: res.code === 0 ? parseInboxRows(tryParseJson(res.stdout)) : null,
      error: clip(redact(res.stderr || res.stdout || `exit ${res.code}`, env), 160),
    };
  };
}
