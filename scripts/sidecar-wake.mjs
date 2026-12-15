#!/usr/bin/env node
/**
 * Persistent SSE wake sidecar for Antigravity App (`sidecars/agentbus-wake`).
 *
 * Watches `<stateDir>/sessions.json` (written by SessionStart / PreInvocation
 * hooks) plus optional explicit env overrides (`AGENTBUS_AGENT` +
 * `AGENTBUS_AGY_CONVERSATION_ID`). For each active wired agent, holds a single
 * persistent `GET /v1/stream` SSE connection and wakes the registered
 * conversation via `agentapi send-message <conversationId> <digest>`.
 *
 * Protocol parity with `opencode-agentbus` and `agentbus-omo-plugin`:
 *   - Backlog frames before `: connected` never wake.
 *   - 20s connect deadline, 60s idle deadline, 60s inbox reconcile.
 *   - Jittered exponential backoff (+/-15%, capped at 30s).
 *   - Confirmed 401/403 (double-checked via REST `/v1/whoami`) or SSE
 *     `event: unauthorized` stops watching that agent permanently.
 *   - Exclusive watcher lock + `agentbus watch-check` prevent duplicate streams.
 *   - Bounded, restart-safe `evaluateWake` persists cursor BEFORE delivery.
 */
import { existsSync, mkdirSync, realpathSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  appendLog,
  clip,
  getAgentApiBin,
  getBaseUrl,
  getCliBin,
  getStateDir,
  oneline,
  PLUGIN_VERSION,
  redact,
  runBin,
  tryParseJson,
} from "./lib/env.mjs";
import { isValidAgentName, resolveKey, verifyKeyBinding } from "./lib/identity.mjs";
import {
  acquireWatcherLock,
  checkExternalWatcher,
  listActiveSessions,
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

const DEFAULT_SCAN_MS = 3_000;
const PASSIVE_RECHECK_MS = 30_000;

export function sidecarStatusPath(stateDir) {
  return join(stateDir, "sidecar-status.json");
}

function writeStatusSnapshot(stateDir, workers) {
  try {
    const file = sidecarStatusPath(stateDir);
    mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
    const snapshot = {
      pid: process.pid,
      version: PLUGIN_VERSION,
      updatedAt: Date.now(),
      agents: {},
    };
    for (const [agent, w] of workers.entries()) {
      snapshot.agents[agent] = {
        state: w.state,
        conversationId: w.conversationId,
        workspace: w.workspace,
        detail: w.detail,
        updatedAt: Date.now(),
      };
    }
    const tmp = `${file}.${process.pid}.tmp`;
    writeFileSync(tmp, JSON.stringify(snapshot, null, 2), { mode: 0o600 });
    renameSync(tmp, file);
  } catch {
    /* best effort diagnostics */
  }
}

function sleepAbortable(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) {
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

export class AgentStreamWorker {
  constructor(agent, session, deps = {}) {
    this.agent = agent;
    this.workspace = session.workspace || "";
    this.conversationId = session.conversationId || "";
    this.env = deps.env || process.env;
    this.stateDir = deps.stateDir || getStateDir(this.env);
    this.baseUrl = deps.baseUrl || getBaseUrl(this.env);
    this.fetchImpl = deps.fetchImpl || globalThis.fetch;
    this.run = deps.run || runBin;
    this.connectTimeoutMs = deps.connectTimeoutMs ?? STREAM_CONNECT_TIMEOUT_MS;
    this.idleDeadlineMs = deps.idleDeadlineMs ?? STREAM_IDLE_DEADLINE_MS;
    this.reconcileMs = deps.reconcileMs ?? STREAM_RECONCILE_MS;
    this.onStateChange = deps.onStateChange || (() => {});

    this.state = "starting";
    this.detail = "";
    this.ac = new AbortController();
    this.lockPath = watcherLockPath(this.stateDir, this.agent);
    this.ownsLock = false;
    this.key = "";
    this.stopped = false;
    this.agentApiMissingWarned = false;
    this.loopPromise = null;
  }

  setState(next, detail = "") {
    this.state = next;
    this.detail = detail;
    writeWatcherMeta(this.stateDir, this.agent, {
      kind: "sidecar",
      state: next,
      detail,
      workspace: this.workspace,
      conversationId: this.conversationId,
    });
    this.onStateChange();
  }

  updateSession(session) {
    if (session.conversationId) this.conversationId = session.conversationId;
    if (session.workspace) this.workspace = session.workspace;
  }

  log(line) {
    return appendLog(`sidecar[${this.agent}] ${line}`, this.env);
  }

  makeInboxReader() {
    return async (_who, argv, timeoutMs = 15_000) => {
      const res = await this.run(getCliBin(this.env), argv, {
        env: this.env,
        extraEnv: { AGENTBUS_AGENT: this.agent, AGENTBUS_API_KEY: this.key },
        cwd: this.workspace || undefined,
        timeoutMs,
      });
      return {
        rows: res.code === 0 ? parseInboxRows(tryParseJson(res.stdout)) : null,
        error: clip(redact(res.stderr || res.stdout || `exit ${res.code}`, this.env), 160),
      };
    };
  }

  async deliverViaAgentApi(digest) {
    const apiBin = getAgentApiBin(this.env);
    let args;
    if (this.conversationId) {
      args = ["send-message", this.conversationId, digest];
    } else if (this.env.AGENTBUS_AGY_NEW_CONVERSATION === "1") {
      args = ["new-conversation", digest];
    } else {
      await this.log("skipping agentapi delivery: no conversationId registered");
      return false;
    }

    const res = await this.run(apiBin, args, {
      env: this.env,
      cwd: this.workspace || undefined,
      timeoutMs: 15_000,
    });
    if (res.code === 0) {
      await this.log(`agentapi ${args[0]} OK (conversation ${this.conversationId || "new"})`);
      return true;
    }
    if (res.code === 127 && !this.agentApiMissingWarned) {
      this.agentApiMissingWarned = true;
      await this.log(`agentapi binary (${apiBin}) unavailable; cannot push into conversation`);
    } else {
      await this.log(`agentapi ${args[0]} failed (exit ${res.code}): ${oneline(res.stderr || res.stdout, 200)}`);
    }
    return false;
  }

  async triggerWake() {
    if (wakeOff(this.env)) return;
    const wakeFile = wakeStatePath(this.agent, this.stateDir);
    try {
      const outcome = await evaluateWake(wakeFile, this.agent, this.makeInboxReader(), {
        log: (line) => {
          void this.log(line);
        },
      });
      if (outcome.action === "deliver") {
        await this.deliverViaAgentApi(outcome.text);
      } else if (outcome.action === "skip_backlog" || outcome.action === "rate_limited") {
        await this.log(outcome.notice);
      }
    } catch (err) {
      await this.log(`wake evaluation failed: ${oneline(err.message, 200)}`);
    }
  }

  async inboxHasMailAfter(cursor) {
    try {
      const url = `${this.baseUrl}/v1/inbox?cursor=${encodeURIComponent(cursor || "0")}&limit=1`;
      const res = await this.fetchImpl(url, {
        headers: {
          Authorization: `Bearer ${this.key}`,
          "X-AgentBus-Agent": this.agent,
        },
        signal: AbortSignal.timeout(10_000),
      });
      if (!res.ok) return false;
      const body = await res.json();
      return Array.isArray(body?.messages) && body.messages.length > 0;
    } catch {
      return false;
    }
  }

  async keyReallyRevoked() {
    try {
      const res = await this.fetchImpl(`${this.baseUrl}/v1/whoami`, {
        headers: {
          Authorization: `Bearer ${this.key}`,
          "X-AgentBus-Agent": this.agent,
        },
        signal: AbortSignal.timeout(15_000),
      });
      return res.status === 401 || res.status === 403;
    } catch {
      return false;
    }
  }

  start() {
    if (!this.loopPromise) {
      this.loopPromise = this.runLifecycle().catch(async (err) => {
        await this.log(`fatal worker error: ${oneline(String(err), 200)}`);
        this.setState("down", oneline(String(err), 120));
      });
    }
    return this.loopPromise;
  }

  async stop() {
    this.stopped = true;
    this.ac.abort();
    if (this.loopPromise) {
      await this.loopPromise.catch(() => {});
    }
    if (this.ownsLock) {
      this.ownsLock = false;
      await releaseWatcherLock(this.lockPath);
    }
  }

  async runLifecycle() {
    if (wakeOff(this.env)) {
      this.setState("off", "AGENTBUS_WAKE=off");
      return;
    }

    const { key, keyPath } = resolveKey(this.agent, this.env);
    if (!key) {
      this.setState("down", `no credential at ${keyPath}`);
      await this.log(`no credential (expected ${keyPath})`);
      return;
    }
    this.key = key;

    const binding = await verifyKeyBinding(this.agent, this.key, {
      workspace: this.workspace,
      env: this.env,
      stateDir: this.stateDir,
      run: this.run,
    });
    if (!binding.ok && !binding.unknown) {
      this.setState("down", binding.detail);
      await this.log(`refused to watch: ${binding.detail}`);
      return;
    }
    if (!binding.ok && binding.unknown) {
      await this.log(`key binding unverified (${binding.detail}); continuing unverified`);
    }

    // Check whether another harness (Claude Code / omo) holds this agent's stream.
    while (!this.ac.signal.aborted) {
      const ext = await checkExternalWatcher(this.agent, this.key, {
        workspace: this.workspace,
        env: this.env,
        run: this.run,
      });
      if (!ext.held) break;
      this.setState("passive", `held by ${ext.summary}`);
      await this.log(`passive: another watcher holds ${this.agent} (${ext.summary})`);
      await sleepAbortable(PASSIVE_RECHECK_MS, this.ac.signal);
    }
    if (this.ac.signal.aborted) return;

    const holder = await acquireWatcherLock(this.lockPath, (msg) => this.log(msg));
    if (holder !== undefined) {
      this.setState("passive", `lock held by pid ${holder}`);
      await this.log(`passive: watcher lock held by pid ${holder}`);
      return;
    }
    this.ownsLock = true;

    const wakeFile = wakeStatePath(this.agent, this.stateDir);
    let baseline = 0;
    let seedFailed = false;
    try {
      if (existsSync(wakeFile)) {
        baseline = readWakeState(wakeFile).state.cursor;
      } else {
        const seeded = await seedWakeCursor(wakeFile, this.agent, this.makeInboxReader());
        if (seeded !== undefined) baseline = seeded;
      }
    } catch (err) {
      seedFailed = true;
      await this.log(`cursor seed failed: ${oneline(err.message, 160)}`);
    }

    try {
      await this.streamLoop(baseline, seedFailed);
    } finally {
      if (this.ownsLock) {
        this.ownsLock = false;
        await releaseWatcherLock(this.lockPath);
      }
    }
  }

  async streamLoop(initialCursor, seedFailed) {
    let lastId = "";
    let reconcileCursor = String(initialCursor || 0);
    let backoff = 1_000;

    while (!this.ac.signal.aborted) {
      let live = Boolean(lastId);
      const attempt = new AbortController();
      const onParentAbort = () => attempt.abort();
      this.ac.signal.addEventListener("abort", onParentAbort, { once: true });

      try {
        const headers = {
          Authorization: `Bearer ${this.key}`,
          "X-AgentBus-Agent": this.agent,
          Accept: "text/event-stream",
          "X-AgentBus-Wake-Capable": "1",
        };
        if (lastId) headers["Last-Event-ID"] = lastId;

        this.setState("connecting", lastId ? `resume ${lastId}` : "initial");
        const connectTimer = setTimeout(() => attempt.abort(), this.connectTimeoutMs);
        let res;
        try {
          res = await this.fetchImpl(`${this.baseUrl}/v1/stream`, {
            headers,
            signal: attempt.signal,
          });
        } finally {
          clearTimeout(connectTimer);
        }

        if (!res.ok || !res.body) {
          await this.log(`stream connect failed: HTTP ${res.status}`);
          if ((res.status === 401 || res.status === 403) && (await this.keyReallyRevoked())) {
            this.setState("down", `credential rejected (HTTP ${res.status})`);
            await this.log("credential confirmed REVOKED/REJECTED by REST — stopping permanently");
            return;
          }
          throw new Error(`HTTP ${res.status}`);
        }

        await this.log(`stream connected${lastId ? ` (resume ${lastId})` : " (live only)"}`);
        if (live) this.setState("live", "");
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
            this.idleDeadlineMs,
          );
          if (done) break;

          if (!seedFailed && Date.now() - lastReconcile >= this.reconcileMs) {
            lastReconcile = Date.now();
            if (await this.inboxHasMailAfter(reconcileCursor)) {
              await this.log("reconcile found mail stream missed — reconnecting to replay");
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
                this.setState("live", "");
                await this.log("backlog ended, now live");
              }
              continue;
            }
            if (parsed.id) lastId = parsed.id;
            if (parsed.event === "unauthorized") {
              this.setState("down", "stream unauthorized");
              await this.log("stream UNAUTHORIZED — credential revoked; stopping permanently");
              return;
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
            await this.log(`arrival: ${oneline(from, 80)} — ${oneline(subj, 120)} (${deliv})`);
            await this.triggerWake();
          }
        }
        await this.log("stream ended; reconnecting");
      } catch (err) {
        if (this.ac.signal.aborted) return;
        await this.log(`stream error: ${oneline(String(err), 200)}`);
      } finally {
        this.ac.signal.removeEventListener("abort", onParentAbort);
      }

      if (this.ac.signal.aborted) return;
      this.setState("connecting", "backoff");
      const delay = jitterDelay(backoff);
      backoff = Math.min(backoff * 2, 30_000);
      await sleepAbortable(delay, this.ac.signal);
    }
  }
}

export class SidecarSupervisor {
  constructor(deps = {}) {
    this.env = deps.env || process.env;
    this.stateDir = deps.stateDir || getStateDir(this.env);
    this.scanMs = Number(this.env.AGENTBUS_SIDECAR_SCAN_MS || deps.scanMs || DEFAULT_SCAN_MS);
    this.workerDeps = deps;
    this.workers = new Map();
    this.timer = null;
    this.stopping = false;
  }

  desiredSessions() {
    const sessions = listActiveSessions(this.stateDir);
    const byAgent = new Map();
    for (const s of sessions) {
      if (isValidAgentName(s.agent)) byAgent.set(s.agent, s);
    }
    const envAgent = String(this.env.AGENTBUS_AGENT || "").trim();
    const envConv = String(this.env.AGENTBUS_AGY_CONVERSATION_ID || "").trim();
    if (envAgent && isValidAgentName(envAgent) && (envConv || this.env.AGENTBUS_AGY_NEW_CONVERSATION === "1")) {
      if (!byAgent.has(envAgent)) {
        byAgent.set(envAgent, {
          agent: envAgent,
          workspace: this.env.AGENTBUS_AGY_WORKSPACE || "",
          conversationId: envConv,
          updatedAt: Date.now(),
        });
      }
    }
    return byAgent;
  }

  sync() {
    if (this.stopping || wakeOff(this.env)) {
      writeStatusSnapshot(this.stateDir, this.workers);
      return;
    }
    const desired = this.desiredSessions();
    for (const [agent, session] of desired.entries()) {
      const existing = this.workers.get(agent);
      if (existing) {
        existing.updateSession(session);
      } else {
        const worker = new AgentStreamWorker(agent, session, {
          ...this.workerDeps,
          env: this.env,
          stateDir: this.stateDir,
          onStateChange: () => writeStatusSnapshot(this.stateDir, this.workers),
        });
        this.workers.set(agent, worker);
        void worker.start();
      }
    }
    writeStatusSnapshot(this.stateDir, this.workers);
  }

  start() {
    void appendLog(`sidecar supervisor started v${PLUGIN_VERSION}`, this.env);
    this.sync();
    this.timer = setInterval(() => this.sync(), this.scanMs);
  }

  async stop() {
    this.stopping = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    await Promise.all([...this.workers.values()].map((w) => w.stop()));
    this.workers.clear();
    writeStatusSnapshot(this.stateDir, this.workers);
    await appendLog("sidecar supervisor stopped", this.env);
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
  const supervisor = new SidecarSupervisor();
  supervisor.start();
  const shutdown = async () => {
    await supervisor.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}
