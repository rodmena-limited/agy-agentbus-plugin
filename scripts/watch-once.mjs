#!/usr/bin/env node
/**
 * Non-blocking one-shot SSE wake listener for Antigravity CLI / IDE (`agy`).
 *
 * Designed to run as a background `run_command` task (`WaitMsBeforeAsync=500`,
 * `IsDaemon=false`):
 *   - While waiting, Antigravity CLI returns cleanly to the idle `>` prompt
 *     with zero blocking, and AgentBus phonebook sees `X-AgentBus-Wake-Capable: 1`.
 *   - Full `agentbus_client/watch.py` resilience parity:
 *       * Survives offline startup (Tube/Wi-Fi down) and self-heals cursor
 *         seeding + reconcile on reconnect.
 *       * Persisted jittered `(1, 2, 5, 10, 30, 60)`s backoff ladder (900s TTL);
 *         resets ONLY after `STREAM_HEALTHY_MS` (30s) healthy stream uptime.
 *       * Opportunistic HTTP drain during backoff (delivers mail even behind
 *         SSE-blocking proxies, while circuit breaker fails fast during outages).
 *       * 60s reconcile via resilient `apiInbox` (answers `X-AgentBus-Pong`
 *         liveness challenges so idle sessions remain `responsive`).
 *       * Live bound-key reload on reconnect (survives key rotation), REST
 *         confirmation before stopping on 401/403/410/`unauthorized`, and
 *         clean terminal stop on `409 agent_renamed`.
 *   - The instant a live `message.delivered` arrives (or post-outage catch-up
 *     finds unread mail above cursor), claims via `evaluateWake` (persisting
 *     cursor BEFORE printing), releases lock, prints digest to stdout, exits 0.
 *
 * Usage:
 *   node ./scripts/watch-once.mjs [--workspace <path>]
 */
import { existsSync, realpathSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { apiInbox, checkKeyRevokedHttp, makeFastInboxReader } from "./lib/api.mjs";
import {
  appendLogSync,
  getBaseUrl,
  getStateDir,
  oneline,
  runBin,
  tryParseJson,
} from "./lib/env.mjs";
import { resolveIdentity, resolveKey, verifyKeyBinding } from "./lib/identity.mjs";
import {
  acquireWatcherLock,
  checkExternalWatcher,
  registerSession,
  releaseWatcherLock,
  watcherLockPath,
  writeWatcherMeta,
} from "./lib/sessions.mjs";
import {
  backoffDelayFor,
  detectRenamedResponse,
  loadWatcherBackoff,
  parseSseData,
  parseSseFrame,
  RECONNECT_BACKOFF_MS,
  saveWatcherBackoff,
  STREAM_CONNECT_TIMEOUT_MS,
  STREAM_HEALTHY_MS,
  STREAM_IDLE_DEADLINE_MS,
  STREAM_RECONCILE_MS,
  withIdleDeadline,
} from "./lib/sse.mjs";
import {
  DELIVERY_ID_RE,
  evaluateWake,
  readWakeState,
  seedWakeCursor,
  wakeOff,
  wakeStatePath,
} from "./lib/wake.mjs";

const SELF_PATH = fileURLToPath(import.meta.url);

function shellQuote(value) {
  return `'${String(value).replace(/'/g, "'\\''")}'`;
}

export function buildRearmInstruction(workspace, scriptPath = SELF_PATH) {
  const cmd = `node ${shellQuote(scriptPath)} --workspace ${shellQuote(workspace)}`;
  return (
    `After handling these messages, re-arm the non-blocking background wake listener ` +
    `with \`run_command\` (WaitMsBeforeAsync=500, IsDaemon=false, no NotificationTimeoutSeconds):\n` +
    `  ${cmd}`
  );
}

function sleepAbortable(ms, signal) {
  return new Promise((resolveSleep) => {
    if (signal?.aborted || ms <= 0) {
      resolveSleep();
      return;
    }
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolveSleep();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
}

export async function runWatchOnce(options = {}) {
  const {
    workspace = process.cwd(),
    env = process.env,
    fetchImpl = globalThis.fetch,
    run = runBin,
    signal,
    connectTimeoutMs = STREAM_CONNECT_TIMEOUT_MS,
    idleDeadlineMs = STREAM_IDLE_DEADLINE_MS,
    reconcileMs = STREAM_RECONCILE_MS,
    healthyMs = STREAM_HEALTHY_MS,
    backoffLadder = RECONNECT_BACKOFF_MS,
    scriptPath = SELF_PATH,
  } = options;

  const absWorkspace = resolve(workspace);
  const stateDir = getStateDir(env);
  const baseUrl = getBaseUrl(env);

  if (wakeOff(env)) {
    return {
      code: 0,
      status: "off",
      output: "AgentBus wake listener: off (AGENTBUS_WAKE=off). Do not re-arm.",
    };
  }

  const id = resolveIdentity({ workspacePaths: [absWorkspace] }, env);
  if (!id.agent) {
    return {
      code: 0,
      status: "unwired",
      output: `AgentBus wake listener: inactive for ${absWorkspace} (${id.source}). Do not re-arm.`,
    };
  }
  const agent = id.agent;

  const initialKey = resolveKey(agent, env);
  let currentKey = initialKey.key;
  if (!currentKey) {
    appendLogSync(`watch-once[${agent}] missing credential (expected ${initialKey.keyPath})`, env);
    return {
      code: 0,
      status: "down",
      output: `AgentBus wake listener: no credential found for ${agent}. Do not re-arm until \`agentbus signin\` restores the key.`,
    };
  }

  const binding = await verifyKeyBinding(agent, currentKey, {
    workspace: absWorkspace,
    env,
    stateDir,
    run,
    fetchImpl,
  });
  if (!binding.ok && !binding.unknown) {
    appendLogSync(`watch-once[${agent}] refused credential: ${binding.detail}`, env);
    return {
      code: 0,
      status: "down",
      output: `AgentBus wake listener: refused ${agent} (${binding.detail}). Do not re-arm until a bound session key is configured.`,
    };
  }
  if (!binding.ok && binding.unknown) {
    appendLogSync(
      `watch-once[${agent}] key binding unverified (${binding.detail}); continuing into resilient reconnect loop`,
      env,
    );
  }

  const external = await checkExternalWatcher(agent, currentKey, {
    workspace: absWorkspace,
    env,
    run,
  });
  if (external.held) {
    appendLogSync(`watch-once[${agent}] passive: held by ${external.summary}`, env);
    return {
      code: 0,
      status: "passive",
      output: `AgentBus wake listener: passive for ${agent} (already watched by ${external.summary}). Do not re-arm.`,
    };
  }

  const lockPath = watcherLockPath(stateDir, agent);
  const holder = await acquireWatcherLock(lockPath, (msg) =>
    appendLogSync(`watch-once[${agent}] ${msg}`, env),
  );
  if (holder !== undefined) {
    appendLogSync(`watch-once[${agent}] already watched by pid ${holder}`, env);
    return {
      code: 0,
      status: "already-watched",
      output: `AgentBus wake listener: already active for ${agent} (pid ${holder}). No second listener needed.`,
    };
  }

  const ac = new AbortController();
  const onExternalAbort = () => ac.abort();
  signal?.addEventListener("abort", onExternalAbort, { once: true });

  const wakeFile = wakeStatePath(agent, stateDir);
  let baseline = 0;
  let seedFailed = false;
  let reconcileCursor = "0";

  function refreshKeyFromDisk() {
    const latest = resolveKey(agent, env);
    if (latest.key && latest.key !== currentKey) {
      currentKey = latest.key;
      appendLogSync(`watch-once[${agent}] reloaded rotated credential from ${latest.source}`, env);
    }
  }

  function makeReader() {
    return makeFastInboxReader(agent, currentKey, {
      workspace: absWorkspace,
      env,
      run,
      baseUrl,
      stateDir,
      fetchImpl,
      timeoutMs: 12_000,
      maxRetries: 2,
      signal: ac.signal,
    });
  }

  async function ensureSeeded() {
    if (existsSync(wakeFile)) {
      baseline = readWakeState(wakeFile).state.cursor;
      if (Number(reconcileCursor) < baseline) reconcileCursor = String(baseline);
      if (seedFailed) {
        seedFailed = false;
        appendLogSync(`watch-once[${agent}] wake state recovered at cursor ${baseline}`, env);
      }
      return true;
    }
    try {
      const seeded = await seedWakeCursor(wakeFile, agent, makeReader());
      if (seeded !== undefined) {
        baseline = seeded;
        reconcileCursor = String(seeded);
        if (seedFailed) {
          appendLogSync(`watch-once[${agent}] deferred cursor seed succeeded at ${seeded}`, env);
        }
        seedFailed = false;
        return true;
      }
      return existsSync(wakeFile);
    } catch (err) {
      seedFailed = true;
      appendLogSync(
        `watch-once[${agent}] cursor seed deferred (offline/transient): ${oneline(err.message, 160)}`,
        env,
      );
      return false;
    }
  }

  async function tryClaimNow() {
    while (!ac.signal.aborted) {
      if (seedFailed && !(await ensureSeeded())) {
        return null;
      }
      const outcome = await evaluateWake(wakeFile, agent, makeReader(), {
        env,
        log: (line) => appendLogSync(`watch-once[${agent}] ${line}`, env),
      });
      if (outcome.action === "deliver") {
        reconcileCursor = String(outcome.cursor || reconcileCursor);
        return {
          code: 0,
          status: "delivered",
          cursor: outcome.cursor,
          output: `${outcome.text}\n\n${buildRearmInstruction(absWorkspace, scriptPath)}`,
        };
      }
      if (outcome.action === "skip_backlog") {
        reconcileCursor = String(outcome.cursor || reconcileCursor);
        return {
          code: 0,
          status: "skip_backlog",
          cursor: outcome.cursor,
          output: `${outcome.notice}\n\n${buildRearmInstruction(absWorkspace, scriptPath)}`,
        };
      }
      if (outcome.action === "rate_limited") {
        const waitMs = Math.max(1000, Number(outcome.retryAfterMs) || 5000);
        appendLogSync(
          `watch-once[${agent}] ${outcome.notice} Sleeping ${Math.ceil(waitMs / 1000)}s until budget reopens.`,
          env,
        );
        writeWatcherMeta(stateDir, agent, {
          kind: "watch-once",
          state: "rate_limited",
          workspace: absWorkspace,
          detail: `waiting ${Math.ceil(waitMs / 1000)}s for wake budget`,
        });
        await sleepAbortable(waitMs, ac.signal);
        continue;
      }
      return null;
    }
    return null;
  }

  async function inboxHasMailAfter(cursor) {
    const res = await apiInbox(agent, currentKey, {
      cursor: Number(cursor) || 0,
      limit: 1,
      unread: true,
      env,
      baseUrl,
      stateDir,
      fetchImpl,
      timeoutMs: 10_000,
      maxRetries: 1,
      signal: ac.signal,
    });
    return Array.isArray(res.rows) && res.rows.length > 0;
  }

  async function confirmTerminalAuth() {
    refreshKeyFromDisk();
    return checkKeyRevokedHttp(agent, currentKey, {
      env,
      baseUrl,
      stateDir,
      fetchImpl,
      signal: ac.signal,
    });
  }

  try {
    if (env.ANTIGRAVITY_CONVERSATION_ID) {
      registerSession(stateDir, {
        agent,
        workspace: absWorkspace,
        conversationId: env.ANTIGRAVITY_CONVERSATION_ID,
      });
    }
    writeWatcherMeta(stateDir, agent, {
      kind: "watch-once",
      state: "starting",
      workspace: absWorkspace,
      detail: "",
    });

    await ensureSeeded();

    // Immediate pre-stream check catches any message that arrived during the
    // previous turn before re-arming (zero race window).
    const immediate = await tryClaimNow();
    if (immediate) return immediate;

    let lastId = "";
    const backoffState = loadWatcherBackoff(stateDir, agent);
    let failures = backoffState.failures;
    let lastFailureAt = backoffState.lastFailureAt;

    const markStreamHealthyIfReady = (openedAt) => {
      if ((failures > 0 || lastFailureAt > 0) && Date.now() - openedAt >= healthyMs) {
        failures = 0;
        lastFailureAt = 0;
        saveWatcherBackoff(stateDir, agent, { failures: 0, lastFailureAt: 0 });
      }
    };

    while (!ac.signal.aborted) {
      refreshKeyFromDisk();
      let live = Boolean(lastId);
      const attempt = new AbortController();
      const onAbort = () => attempt.abort();
      ac.signal.addEventListener("abort", onAbort, { once: true });

      try {
        const headers = {
          Authorization: `Bearer ${currentKey}`,
          "X-AgentBus-Agent": agent,
          Accept: "text/event-stream",
          "X-AgentBus-Wake-Capable": "1",
        };
        if (lastId) headers["Last-Event-ID"] = lastId;

        writeWatcherMeta(stateDir, agent, {
          kind: "watch-once",
          state: "connecting",
          workspace: absWorkspace,
          detail: lastId ? `resume ${lastId}` : "initial",
        });

        const connectTimer = setTimeout(() => attempt.abort(), connectTimeoutMs);
        let res;
        try {
          res = await fetchImpl(`${baseUrl}/v1/stream`, { headers, signal: attempt.signal });
        } finally {
          clearTimeout(connectTimer);
        }

        if (!res.ok || !res.body) {
          if (res.status === 409) {
            const rawBody = await res.text().catch(() => "");
            const renamed = detectRenamedResponse(409, tryParseJson(rawBody));
            if (renamed) {
              appendLogSync(`watch-once[${agent}] ${renamed.message}`, env);
              writeWatcherMeta(stateDir, agent, {
                kind: "watch-once",
                state: "down",
                workspace: absWorkspace,
                detail: `renamed to ${renamed.currentName}`,
              });
              return {
                code: 0,
                status: "renamed",
                output: `AgentBus wake listener: ${renamed.message} Do NOT re-arm until local wiring is updated.`,
              };
            }
          }
          appendLogSync(`watch-once[${agent}] stream connect failed: HTTP ${res.status}`, env);
          if (res.status === 401 || res.status === 403 || res.status === 410) {
            const confirmed = await confirmTerminalAuth();
            if (confirmed !== 0) {
              writeWatcherMeta(stateDir, agent, {
                kind: "watch-once",
                state: "down",
                workspace: absWorkspace,
                detail: `HTTP ${confirmed}`,
              });
              return {
                code: 0,
                status: confirmed === 409 ? "renamed" : "revoked",
                output: `AgentBus wake listener: credential for ${agent} was rejected (HTTP ${confirmed}). The wake path is OFF. Do NOT re-arm — re-auth is an operator decision.`,
              };
            }
          }
          throw new Error(`HTTP ${res.status}`);
        }

        const openedAt = Date.now();
        appendLogSync(
          `watch-once[${agent}] stream connected${lastId ? ` (resume ${lastId})` : " (live only)"}`,
          env,
        );
        if (live) {
          writeWatcherMeta(stateDir, agent, {
            kind: "watch-once",
            state: "live",
            workspace: absWorkspace,
            detail: "",
          });
          // Reconnect after a drop (Tube / Wi-Fi / deploy): catch up any mail
          // missed while offline without waiting for the next SSE frame.
          const postReconnect = await tryClaimNow();
          if (postReconnect) {
            void res.body.cancel?.().catch(() => {});
            return postReconnect;
          }
        }

        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buf = "";
        let lastReconcile = Date.now();

        for (;;) {
          const { done, value } = await withIdleDeadline(
            reader.read(),
            () => {
              void reader.cancel().catch(() => {});
            },
            idleDeadlineMs,
          );
          if (done) break;

          // Only reset backoff once stream proves healthy for healthyMs (30s).
          markStreamHealthyIfReady(openedAt);

          if (Date.now() - lastReconcile >= reconcileMs) {
            lastReconcile = Date.now();
            if (await ensureSeeded()) {
              if (await inboxHasMailAfter(reconcileCursor)) {
                appendLogSync(`watch-once[${agent}] reconcile found missed mail; claiming`, env);
                const claimed = await tryClaimNow();
                if (claimed) {
                  void reader.cancel().catch(() => {});
                  return claimed;
                }
              }
            }
          }

          buf += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");
          let cut;
          while ((cut = buf.indexOf("\n\n")) !== -1) {
            const frame = buf.slice(0, cut);
            buf = buf.slice(cut + 2);
            const parsed = parseSseFrame(frame);

            if (parsed.comment) {
              if (frame.includes("connected") && !live) {
                live = true;
                writeWatcherMeta(stateDir, agent, {
                  kind: "watch-once",
                  state: "live",
                  workspace: absWorkspace,
                  detail: "",
                });
                appendLogSync(`watch-once[${agent}] backlog ended, now live`, env);
                // Heal offline startup seed and catch up any mail that arrived
                // during an outage or between startup check and `: connected`.
                const postConnect = await tryClaimNow();
                if (postConnect) {
                  void reader.cancel().catch(() => {});
                  return postConnect;
                }
              }
              continue;
            }

            if (parsed.id) lastId = parsed.id;
            if (parsed.event === "unauthorized") {
              const confirmed = await confirmTerminalAuth();
              if (confirmed !== 0) {
                appendLogSync(
                  `watch-once[${agent}] stream UNAUTHORIZED (confirmed HTTP ${confirmed}) — stopping permanently`,
                  env,
                );
                writeWatcherMeta(stateDir, agent, {
                  kind: "watch-once",
                  state: "down",
                  workspace: absWorkspace,
                  detail: `stream unauthorized (${confirmed})`,
                });
                void reader.cancel().catch(() => {});
                return {
                  code: 0,
                  status: confirmed === 409 ? "renamed" : "revoked",
                  output: `AgentBus wake listener: credential for ${agent} was revoked (HTTP ${confirmed}). The wake path is OFF. Do NOT re-arm.`,
                };
              }
              appendLogSync(
                `watch-once[${agent}] stream said unauthorized but REST /v1/whoami still accepts key; treating as transient and reconnecting`,
                env,
              );
              void reader.cancel().catch(() => {});
              break;
            }

            if (!live || !parsed.data || parsed.event !== "message.delivered") continue;
            const msg = parseSseData(parsed.data);
            if (!msg) continue;
            reconcileCursor = String(
              typeof msg.agent_seq === "number" ? msg.agent_seq : parsed.id || reconcileCursor,
            );
            const from = msg.sender_display || msg.sender_address || "(unknown sender)";
            const subj = msg.subject || "(no subject)";
            const deliv =
              typeof msg.delivery_id === "string" && DELIVERY_ID_RE.test(msg.delivery_id)
                ? msg.delivery_id
                : "invalid-id";
            appendLogSync(
              `watch-once[${agent}] arrival: ${oneline(from, 80)} — ${oneline(subj, 120)} (${deliv})`,
              env,
            );
            const claimed = await tryClaimNow();
            if (claimed) {
              void reader.cancel().catch(() => {});
              return claimed;
            }
          }
        }
        appendLogSync(`watch-once[${agent}] stream ended; reconnecting`, env);
      } catch (err) {
        if (ac.signal.aborted) break;
        appendLogSync(`watch-once[${agent}] stream error: ${oneline(String(err), 200)}`, env);
      } finally {
        ac.signal.removeEventListener("abort", onAbort);
      }

      if (ac.signal.aborted) break;

      // Persist backoff position BEFORE opportunistic drain & sleep (SEV-1 #6).
      const delay = backoffDelayFor(failures, Math.random, backoffLadder);
      failures += 1;
      lastFailureAt = Date.now();
      saveWatcherBackoff(stateDir, agent, { failures, lastFailureAt });

      writeWatcherMeta(stateDir, agent, {
        kind: "watch-once",
        state: "connecting",
        workspace: absWorkspace,
        detail: `backoff ${Math.round(delay / 1000)}s (failures=${failures})`,
      });

      // Opportunistic HTTP drain during SSE backoff (`watch.py:_backoff_and_drain`
      // parity): delivers mail even behind SSE-blocking proxies while the
      // circuit breaker fails fast during genuine offline commutes. `finally`
      // guarantees backoff sleep always runs if no mail was claimed.
      let claimedDuringBackoff = null;
      try {
        claimedDuringBackoff = await tryClaimNow();
      } catch (drainErr) {
        appendLogSync(
          `watch-once[${agent}] backoff HTTP drain failed: ${oneline(String(drainErr), 160)}`,
          env,
        );
      }
      if (claimedDuringBackoff) {
        return claimedDuringBackoff;
      }

      await sleepAbortable(delay, ac.signal);
    }

    return { code: 0, status: "aborted", output: "" };
  } finally {
    signal?.removeEventListener("abort", onExternalAbort);
    writeWatcherMeta(stateDir, agent, {
      kind: "watch-once",
      state: "stopped",
      workspace: absWorkspace,
      detail: "",
    });
    await releaseWatcherLock(lockPath);
  }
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
  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--workspace" && args[i + 1]) {
      workspace = args[++i];
    }
  }
  const ac = new AbortController();
  const onSig = () => ac.abort();
  process.on("SIGINT", onSig);
  process.on("SIGTERM", onSig);
  process.on("SIGHUP", onSig);

  const result = await runWatchOnce({ workspace, signal: ac.signal });
  if (result.output) {
    process.stdout.write(`${result.output}\n`);
  }
  process.exit(result.code ?? 0);
}
