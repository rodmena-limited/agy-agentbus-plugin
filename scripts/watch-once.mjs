#!/usr/bin/env node
/**
 * Non-blocking one-shot SSE wake listener for Antigravity CLI / IDE (`agy`).
 *
 * Designed to run as a background `run_command` task (`WaitMsBeforeAsync=500`,
 * `IsDaemon=false`):
 *   - While waiting, Antigravity CLI returns cleanly to the idle `>` prompt
 *     with zero blocking, and AgentBus phonebook sees `X-AgentBus-Wake-Capable: 1`.
 *   - The instant a live `message.delivered` SSE frame arrives (or if unread
 *     mail above the durable cursor arrived during the previous turn), this
 *     script claims the batch through `evaluateWake` (persisting the monotonic
 *     cursor BEFORE printing), releases the watcher lock, prints the bounded
 *     wake digest to stdout, and exits 0.
 *   - Antigravity's reactive task-completion wakeup automatically resumes the
 *     idle session with stdout; the session handles the mail and re-arms.
 *
 * Usage:
 *   node ./scripts/watch-once.mjs [--workspace <path>]
 */
import { existsSync, realpathSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  appendLogSync,
  clip,
  getBaseUrl,
  getCliBin,
  getStateDir,
  oneline,
  redact,
  runBin,
  tryParseJson,
} from "./lib/env.mjs";
import { resolveIdentity, resolveKey, verifyKeyBinding } from "./lib/identity.mjs";
import {
  acquireWatcherLock,
  checkExternalWatcher,
  releaseWatcherLock,
  watcherLockPath,
  writeWatcherMeta,
} from "./lib/sessions.mjs";
import {
  jitterDelay,
  parseSseData,
  parseSseFrame,
  STREAM_CONNECT_TIMEOUT_MS,
  STREAM_IDLE_DEADLINE_MS,
  STREAM_RECONCILE_MS,
  withIdleDeadline,
} from "./lib/sse.mjs";
import {
  DELIVERY_ID_RE,
  evaluateWake,
  parseInboxRows,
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
    if (signal?.aborted) {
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

  const { key, keyPath } = resolveKey(agent, env);
  if (!key) {
    appendLogSync(`watch-once[${agent}] missing credential (expected ${keyPath})`, env);
    return {
      code: 0,
      status: "down",
      output: `AgentBus wake listener: no credential found for ${agent}. Do not re-arm until \`agentbus signin\` restores the key.`,
    };
  }

  const binding = await verifyKeyBinding(agent, key, {
    workspace: absWorkspace,
    env,
    stateDir,
    run,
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
    appendLogSync(`watch-once[${agent}] key binding unverified (${binding.detail}); continuing`, env);
  }

  const external = await checkExternalWatcher(agent, key, {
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

  const makeInboxReader = () => async (_who, argv, timeoutMs = 15_000) => {
    const res = await run(getCliBin(env), argv, {
      env,
      extraEnv: { AGENTBUS_AGENT: agent, AGENTBUS_API_KEY: key },
      cwd: absWorkspace,
      timeoutMs,
    });
    return {
      rows: res.code === 0 ? parseInboxRows(tryParseJson(res.stdout)) : null,
      error: clip(redact(res.stderr || res.stdout || `exit ${res.code}`, env), 160),
    };
  };

  const inboxFn = makeInboxReader();
  const wakeFile = wakeStatePath(agent, stateDir);

  async function tryClaimNow() {
    const outcome = await evaluateWake(wakeFile, agent, inboxFn, {
      log: (line) => appendLogSync(`watch-once[${agent}] ${line}`, env),
    });
    if (outcome.action === "deliver") {
      return {
        code: 0,
        status: "delivered",
        cursor: outcome.cursor,
        output: `${outcome.text}\n\n${buildRearmInstruction(absWorkspace, scriptPath)}`,
      };
    }
    if (outcome.action === "skip_backlog") {
      return {
        code: 0,
        status: "skip_backlog",
        cursor: outcome.cursor,
        output: `${outcome.notice}\n\n${buildRearmInstruction(absWorkspace, scriptPath)}`,
      };
    }
    if (outcome.action === "rate_limited") {
      return {
        code: 0,
        status: "rate_limited",
        output: `${outcome.notice} Wait before re-arming the wake listener.`,
      };
    }
    return null;
  }

  async function inboxHasMailAfter(cursor) {
    try {
      const url = `${baseUrl}/v1/inbox?cursor=${encodeURIComponent(cursor || "0")}&limit=1`;
      const res = await fetchImpl(url, {
        headers: { Authorization: `Bearer ${key}`, "X-AgentBus-Agent": agent },
        signal: AbortSignal.timeout(10_000),
      });
      if (!res.ok) return false;
      const body = await res.json();
      return Array.isArray(body?.messages) && body.messages.length > 0;
    } catch {
      return false;
    }
  }

  async function keyReallyRevoked() {
    try {
      const res = await fetchImpl(`${baseUrl}/v1/whoami`, {
        headers: { Authorization: `Bearer ${key}`, "X-AgentBus-Agent": agent },
        signal: AbortSignal.timeout(15_000),
      });
      return res.status === 401 || res.status === 403;
    } catch {
      return false;
    }
  }

  try {
    writeWatcherMeta(stateDir, agent, {
      kind: "watch-once",
      state: "starting",
      workspace: absWorkspace,
      detail: "",
    });

    // Seed cursor only when no wake state exists yet (preserve SessionStart cursor).
    let baseline = 0;
    let seedFailed = false;
    try {
      if (existsSync(wakeFile)) {
        baseline = readWakeState(wakeFile).state.cursor;
      } else {
        const seeded = await seedWakeCursor(wakeFile, agent, inboxFn);
        if (seeded !== undefined) baseline = seeded;
      }
    } catch (err) {
      seedFailed = true;
      appendLogSync(`watch-once[${agent}] cursor seed failed: ${oneline(err.message, 160)}`, env);
    }

    // Immediate pre-stream check catches any message that arrived during the
    // previous turn before re-arming (zero race window).
    const immediate = await tryClaimNow();
    if (immediate) return immediate;

    let lastId = "";
    let reconcileCursor = String(baseline || 0);
    let backoff = 1_000;

    while (!ac.signal.aborted) {
      let live = Boolean(lastId);
      const attempt = new AbortController();
      const onAbort = () => attempt.abort();
      ac.signal.addEventListener("abort", onAbort, { once: true });

      try {
        const headers = {
          Authorization: `Bearer ${key}`,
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
          appendLogSync(`watch-once[${agent}] stream connect failed: HTTP ${res.status}`, env);
          if ((res.status === 401 || res.status === 403) && (await keyReallyRevoked())) {
            writeWatcherMeta(stateDir, agent, {
              kind: "watch-once",
              state: "down",
              workspace: absWorkspace,
              detail: `HTTP ${res.status}`,
            });
            return {
              code: 0,
              status: "revoked",
              output: `AgentBus wake listener: credential for ${agent} was rejected (HTTP ${res.status}). The wake path is OFF. Do NOT re-arm — re-auth is an operator decision.`,
            };
          }
          throw new Error(`HTTP ${res.status}`);
        }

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
        }
        backoff = 1_000;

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

          if (!seedFailed && Date.now() - lastReconcile >= reconcileMs) {
            lastReconcile = Date.now();
            if (await inboxHasMailAfter(reconcileCursor)) {
              appendLogSync(`watch-once[${agent}] reconcile found missed mail; claiming`, env);
              const claimed = await tryClaimNow();
              if (claimed) {
                void reader.cancel().catch(() => {});
                return claimed;
              }
              void reader.cancel().catch(() => {});
              break;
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
                // Close the small window between initial inbox check and `: connected`.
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
              appendLogSync(`watch-once[${agent}] stream UNAUTHORIZED — stopping permanently`, env);
              writeWatcherMeta(stateDir, agent, {
                kind: "watch-once",
                state: "down",
                workspace: absWorkspace,
                detail: "stream unauthorized",
              });
              void reader.cancel().catch(() => {});
              return {
                code: 0,
                status: "revoked",
                output: `AgentBus wake listener: credential for ${agent} was revoked (unauthorized). The wake path is OFF. Do NOT re-arm.`,
              };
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
      writeWatcherMeta(stateDir, agent, {
        kind: "watch-once",
        state: "connecting",
        workspace: absWorkspace,
        detail: "backoff",
      });
      const delay = jitterDelay(backoff);
      backoff = Math.min(backoff * 2, 30_000);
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
