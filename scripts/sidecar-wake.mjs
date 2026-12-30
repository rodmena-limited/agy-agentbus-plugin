#!/usr/bin/env node
/**
 * Persistent SSE wake sidecar for Antigravity App (`sidecars/agentbus-wake`).
 *
 * Watches `<stateDir>/sessions.json`, `~/.config/agentbus/agy-workspaces.txt`,
 * `AGENTBUS_AGY_WATCH_WORKSPACES`, and optional explicit env overrides. For
 * each wired agent, holds a single persistent `GET /v1/stream` SSE connection
 * and wakes the conversation via `agentapi send-message` or `new-conversation`.
 *
 * Full resilience parity with `agentbus_client/watch.py`:
 *   - Backlog frames before `: connected` never wake; post-outage catch-up
 *     runs on `: connected` / reconnect so mail arriving while offline wakes.
 *   - Offline startup self-heals cursor seeding (`seedFailed` recovers cleanly).
 *   - Persisted jittered `(1, 2, 5, 10, 30, 60)`s backoff ladder (900s TTL);
 *     resets ONLY after `STREAM_HEALTHY_MS` (30s) healthy stream uptime.
 *   - Opportunistic HTTP drain during SSE backoff (`try/finally` sleep).
 *   - 60s reconcile via resilient `apiInbox` (answers `X-AgentBus-Pong` so
 *     idle App sessions remain `responsive`).
 *   - Live bound-key reload on reconnect, REST-confirmed 401/403/410/`unauthorized`
 *     permanent stop, and `409 agent_renamed` terminal handling.
 */
import { existsSync, mkdirSync, readFileSync, realpathSync, renameSync, writeFileSync } from "node:fs";
import { delimiter, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { apiInbox, checkKeyRevokedHttp, makeFastInboxReader } from "./lib/api.mjs";
import {
  appendLog,
  getAgentApiBin,
  getBaseUrl,
  getConfigDir,
  getStateDir,
  oneline,
  PLUGIN_VERSION,
  runBin,
  tryParseJson,
} from "./lib/env.mjs";
import { findDeclaredAgent, isValidAgentName, resolveKey, verifyKeyBinding } from "./lib/identity.mjs";
import {
  acquireWatcherLock,
  checkExternalWatcher,
  listActiveSessions,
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
    this.healthyMs = deps.healthyMs ?? STREAM_HEALTHY_MS;
    this.backoffLadder = deps.backoffLadder ?? RECONNECT_BACKOFF_MS;
    this.onStateChange = deps.onStateChange || (() => {});

    this.state = "starting";
    this.detail = "";
    this.ac = new AbortController();
    this.lockPath = watcherLockPath(this.stateDir, this.agent);
    this.ownsLock = false;
    this.key = "";
    this.seedFailed = false;
    this.reconcileCursor = "0";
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

  refreshKeyFromDisk() {
    const latest = resolveKey(this.agent, this.env);
    if (latest.key && latest.key !== this.key) {
      this.key = latest.key;
      void this.log(`reloaded rotated credential from ${latest.source}`);
    }
  }

  makeInboxReader() {
    return makeFastInboxReader(this.agent, this.key, {
      workspace: this.workspace,
      env: this.env,
      run: this.run,
      baseUrl: this.baseUrl,
      stateDir: this.stateDir,
      fetchImpl: this.fetchImpl,
      timeoutMs: 12_000,
      maxRetries: 2,
      signal: this.ac.signal,
    });
  }

  async ensureSeeded() {
    const wakeFile = wakeStatePath(this.agent, this.stateDir);
    if (existsSync(wakeFile)) {
      const cursor = readWakeState(wakeFile).state.cursor;
      if (Number(this.reconcileCursor) < cursor) this.reconcileCursor = String(cursor);
      if (this.seedFailed) {
        this.seedFailed = false;
        await this.log(`wake state recovered at cursor ${cursor}`);
      }
      return true;
    }
    try {
      const seeded = await seedWakeCursor(wakeFile, this.agent, this.makeInboxReader());
      if (seeded !== undefined) {
        this.reconcileCursor = String(seeded);
        if (this.seedFailed) {
          await this.log(`deferred cursor seed succeeded at ${seeded}`);
        }
        this.seedFailed = false;
        return true;
      }
      return existsSync(wakeFile);
    } catch (err) {
      this.seedFailed = true;
      await this.log(`cursor seed deferred (offline/transient): ${oneline(err.message, 160)}`);
      return false;
    }
  }

  async deliverViaAgentApi(digest) {
    const apiBin = getAgentApiBin(this.env);
    let args;
    if (this.conversationId) {
      args = ["send-message", this.conversationId, digest];
    } else if (this.env.AGENTBUS_AGY_NEW_CONVERSATION !== "0") {
      args = ["new-conversation", digest];
    } else {
      await this.log(
        "skipping agentapi delivery: no conversationId registered and new-conversation disabled",
      );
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
      await this.log(
        `agentapi ${args[0]} failed (exit ${res.code}): ${oneline(res.stderr || res.stdout, 200)}`,
      );
    }
    return false;
  }

  async triggerWake() {
    if (wakeOff(this.env)) return;
    if (this.seedFailed && !(await this.ensureSeeded())) return;
    const wakeFile = wakeStatePath(this.agent, this.stateDir);
    try {
      const outcome = await evaluateWake(wakeFile, this.agent, this.makeInboxReader(), {
        env: this.env,
        log: (line) => {
          void this.log(line);
        },
      });
      if (outcome.action === "deliver") {
        if (outcome.cursor) this.reconcileCursor = String(outcome.cursor);
        await this.deliverViaAgentApi(outcome.text);
      } else if (outcome.action === "skip_backlog" || outcome.action === "rate_limited") {
        if (outcome.cursor) this.reconcileCursor = String(outcome.cursor);
        await this.log(outcome.notice);
      }
    } catch (err) {
      await this.log(`wake evaluation failed: ${oneline(err.message, 200)}`);
    }
  }

  async inboxHasMailAfter(cursor) {
    const res = await apiInbox(this.agent, this.key, {
      cursor: Number(cursor) || 0,
      limit: 1,
      unread: true,
      env: this.env,
      baseUrl: this.baseUrl,
      stateDir: this.stateDir,
      fetchImpl: this.fetchImpl,
      timeoutMs: 10_000,
      maxRetries: 1,
      signal: this.ac.signal,
    });
    return Array.isArray(res.rows) && res.rows.length > 0;
  }

  async confirmTerminalAuth() {
    this.refreshKeyFromDisk();
    return checkKeyRevokedHttp(this.agent, this.key, {
      env: this.env,
      baseUrl: this.baseUrl,
      stateDir: this.stateDir,
      fetchImpl: this.fetchImpl,
      signal: this.ac.signal,
    });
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
      fetchImpl: this.fetchImpl,
    });
    if (!binding.ok && !binding.unknown) {
      this.setState("down", binding.detail);
      await this.log(`refused to watch: ${binding.detail}`);
      return;
    }
    if (!binding.ok && binding.unknown) {
      await this.log(
        `key binding unverified (${binding.detail}); continuing into resilient reconnect loop`,
      );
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

    await this.ensureSeeded();

    try {
      await this.streamLoop();
    } finally {
      if (this.ownsLock) {
        this.ownsLock = false;
        await releaseWatcherLock(this.lockPath);
      }
    }
  }

  async streamLoop() {
    let lastId = "";
    const backoffState = loadWatcherBackoff(this.stateDir, this.agent);
    let failures = backoffState.failures;
    let lastFailureAt = backoffState.lastFailureAt;

    const markStreamHealthyIfReady = (openedAt) => {
      if ((failures > 0 || lastFailureAt > 0) && Date.now() - openedAt >= this.healthyMs) {
        failures = 0;
        lastFailureAt = 0;
        saveWatcherBackoff(this.stateDir, this.agent, { failures: 0, lastFailureAt: 0 });
      }
    };

    while (!this.ac.signal.aborted) {
      this.refreshKeyFromDisk();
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
          if (res.status === 409) {
            const rawBody = await res.text().catch(() => "");
            const renamed = detectRenamedResponse(409, tryParseJson(rawBody));
            if (renamed) {
              this.setState("down", `renamed to ${renamed.currentName}`);
              await this.log(renamed.message);
              return;
            }
          }
          await this.log(`stream connect failed: HTTP ${res.status}`);
          if (res.status === 401 || res.status === 403 || res.status === 410) {
            const confirmed = await this.confirmTerminalAuth();
            if (confirmed !== 0) {
              this.setState("down", `credential rejected (HTTP ${confirmed})`);
              await this.log(
                `credential confirmed REVOKED/REJECTED by REST (HTTP ${confirmed}) — stopping permanently`,
              );
              return;
            }
          }
          throw new Error(`HTTP ${res.status}`);
        }

        const openedAt = Date.now();
        await this.log(`stream connected${lastId ? ` (resume ${lastId})` : " (live only)"}`);
        if (live) {
          this.setState("live", "");
          // Reconnect after drop/outage: drain any mail missed while offline.
          await this.triggerWake();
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
            this.idleDeadlineMs,
          );
          if (done) break;

          // Only reset backoff once stream stays open & healthy for healthyMs (30s).
          markStreamHealthyIfReady(openedAt);

          if (Date.now() - lastReconcile >= this.reconcileMs) {
            lastReconcile = Date.now();
            if (await this.ensureSeeded()) {
              if (await this.inboxHasMailAfter(this.reconcileCursor)) {
                await this.log("reconcile found missed mail; waking directly");
                await this.triggerWake();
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
                this.setState("live", "");
                await this.log("backlog ended, now live");
                // Heal offline startup seed and catch up any mail that arrived
                // during an offline gap or connect window.
                await this.triggerWake();
              }
              continue;
            }
            if (parsed.id) lastId = parsed.id;
            if (parsed.event === "unauthorized") {
              const confirmed = await this.confirmTerminalAuth();
              if (confirmed !== 0) {
                this.setState("down", `stream unauthorized (${confirmed})`);
                await this.log(
                  `stream UNAUTHORIZED (confirmed HTTP ${confirmed}) — credential revoked; stopping permanently`,
                );
                return;
              }
              await this.log(
                "stream said unauthorized but REST /v1/whoami still accepts key; treating as transient and reconnecting",
              );
              void reader.cancel().catch(() => {});
              break;
            }
            if (!live || !parsed.data || parsed.event !== "message.delivered") continue;

            const msg = parseSseData(parsed.data);
            if (!msg) continue;
            this.reconcileCursor = String(
              typeof msg.agent_seq === "number" ? msg.agent_seq : parsed.id || this.reconcileCursor,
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

      // Persist backoff position BEFORE opportunistic drain & sleep (SEV-1 #6).
      const delay = backoffDelayFor(failures, Math.random, this.backoffLadder);
      failures += 1;
      lastFailureAt = Date.now();
      saveWatcherBackoff(this.stateDir, this.agent, { failures, lastFailureAt });

      this.setState("connecting", `backoff ${Math.round(delay / 1000)}s (failures=${failures})`);

      // Opportunistic HTTP drain during SSE backoff (`watch.py:_backoff_and_drain`):
      // delivers mail even behind SSE-blocking proxies while circuit breaker
      // fails fast during true outages. `finally` guarantees sleep always runs.
      try {
        await this.triggerWake();
      } catch (drainErr) {
        await this.log(`backoff HTTP drain failed: ${oneline(String(drainErr), 160)}`);
      } finally {
        await sleepAbortable(delay, this.ac.signal);
      }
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

    // Zero-prompt discovery: watch wired workspaces from `agy-workspaces.txt`
    // and optional `AGENTBUS_AGY_WATCH_WORKSPACES` BEFORE any conversation exists.
    const workspaceDirs = [];
    try {
      const listing = readFileSync(join(getConfigDir(this.env), "agy-workspaces.txt"), "utf8");
      for (const raw of listing.split(/\r?\n/)) {
        const p = raw.trim();
        if (p) workspaceDirs.push(p);
      }
    } catch {
      /* no agy-workspaces.txt yet */
    }
    const extraDirs = String(this.env.AGENTBUS_AGY_WATCH_WORKSPACES || "").trim();
    if (extraDirs) {
      for (const part of extraDirs.split(new RegExp(`[${delimiter},]`))) {
        const p = part.trim();
        if (p) workspaceDirs.push(p);
      }
    }
    for (const dir of workspaceDirs) {
      const declared = findDeclaredAgent(dir);
      if (declared && !declared.invalid && declared.agent && !byAgent.has(declared.agent)) {
        byAgent.set(declared.agent, {
          agent: declared.agent,
          workspace: dir,
          conversationId: "",
          updatedAt: Date.now(),
        });
      }
    }

    const envAgent = String(this.env.AGENTBUS_AGENT || "").trim();
    const envConv = String(this.env.AGENTBUS_AGY_CONVERSATION_ID || "").trim();
    if (envAgent && isValidAgentName(envAgent) && !byAgent.has(envAgent)) {
      byAgent.set(envAgent, {
        agent: envAgent,
        workspace: this.env.AGENTBUS_AGY_WORKSPACE || "",
        conversationId: envConv,
        updatedAt: Date.now(),
      });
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
