import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { registerSession, watcherLockPath } from "../scripts/lib/sessions.mjs";
import { readWakeState, wakeStatePath } from "../scripts/lib/wake.mjs";
import { AgentStreamWorker } from "../scripts/sidecar-wake.mjs";

const REPO_ROOT = resolve(fileURLToPath(new URL("..", import.meta.url)));
const SIDECAR_SCRIPT = join(REPO_ROOT, "scripts", "sidecar-wake.mjs");

const cleanups = [];
afterEach(async () => {
  while (cleanups.length) {
    const fn = cleanups.pop();
    await fn();
  }
});

async function waitFor(predicate, timeoutMs = 5000, stepMs = 25) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await predicate();
    if (val) return val;
    await new Promise((r) => setTimeout(r, stepMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

function createStubServer(handler) {
  return new Promise((resolveServer) => {
    const sockets = new Set();
    const server = http.createServer(handler);
    server.on("connection", (s) => {
      sockets.add(s);
      s.on("close", () => sockets.delete(s));
    });
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      cleanups.push(
        () =>
          new Promise((done) => {
            for (const s of sockets) s.destroy();
            server.close(() => done());
          }),
      );
      resolveServer({ server, url: `http://127.0.0.1:${addr.port}` });
    });
  });
}

function makeSidecarFixture(options = {}) {
  const root = mkdtempSync(join(tmpdir(), "agy-agentbus-sidecar-"));
  cleanups.push(() => rmSync(root, { recursive: true, force: true }));
  const cfg = join(root, "config");
  const state = join(root, "state");
  const ws = join(root, "workspace");
  const binDir = join(root, "bin");
  mkdirSync(join(cfg, "keys"), { recursive: true });
  mkdirSync(state, { recursive: true });
  mkdirSync(ws, { recursive: true });
  mkdirSync(binDir, { recursive: true });

  const agent = options.agent || "sidecar-agent";
  writeFileSync(
    join(cfg, "keys", `${agent}.env`),
    `export AGENTBUS_API_KEY="ab_sk_sidecar_test_key_999"\n`,
  );

  const inboxFile = join(root, "inbox.json");
  writeFileSync(inboxFile, JSON.stringify(options.inboxRows || []));

  const agentApiLog = join(root, "agentapi-calls.jsonl");
  const fakeAgentApi = join(binDir, "agentapi");
  writeFileSync(
    fakeAgentApi,
    `#!/usr/bin/env node
import { appendFileSync } from "node:fs";
appendFileSync(${JSON.stringify(agentApiLog)}, JSON.stringify(process.argv.slice(2)) + "\\n");
process.exit(0);
`,
  );
  chmodSync(fakeAgentApi, 0o755);

  const fakeCli = join(binDir, "agentbus");
  const watchCheckCode = options.watchCheckCode ?? 0;
  const watchCheckBody = options.watchCheckBody ?? { holders: [] };
  writeFileSync(
    fakeCli,
    `#!/usr/bin/env node
import { readFileSync } from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "whoami") {
  process.stdout.write(JSON.stringify({ key: { bound_agents: [${JSON.stringify(agent)}], scope: "send" } }));
  process.exit(0);
}
if (args[0] === "watch-check") {
  process.stdout.write(${JSON.stringify(JSON.stringify(watchCheckBody))});
  process.exit(${watchCheckCode});
}
if (args[0] === "inbox") {
  const rows = JSON.parse(readFileSync(${JSON.stringify(inboxFile)}, "utf8"));
  const idx = args.indexOf("--cursor");
  const cursor = idx !== -1 ? Number(args[idx + 1] || "0") : 0;
  process.stdout.write(JSON.stringify(rows.filter((r) => (r.agent_seq || 0) > cursor)));
  process.exit(0);
}
process.exit(0);
`,
  );
  chmodSync(fakeCli, 0o755);

  const readDeliveries = () => {
    if (!existsSync(agentApiLog)) return [];
    return readFileSync(agentApiLog, "utf8")
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line));
  };

  return {
    root,
    cfg,
    state,
    ws,
    agent,
    inboxFile,
    fakeCli,
    fakeAgentApi,
    readDeliveries,
    setInboxRows: (rows) => writeFileSync(inboxFile, JSON.stringify(rows)),
  };
}

describe("Antigravity App SSE sidecar integration (R10)", () => {
  it("ignores backlog before ': connected' and wakes conversation via agentapi on live message.delivered", async () => {
    const fx = makeSidecarFixture({
      inboxRows: [
        { delivery_id: "01OLD00001", subject: "Backlog item", sender_display: "old-peer", agent_seq: 5 },
      ],
    });
    let streamRes;
    const { url } = await createStubServer((req, res) => {
      if (req.url?.startsWith("/v1/stream")) {
        assert.equal(req.headers["x-agentbus-wake-capable"], "1");
        assert.equal(req.headers["x-agentbus-agent"], fx.agent);
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        // Backlog event before ': connected' MUST NOT wake.
        res.write(
          `id: 5\nevent: message.delivered\ndata: ${JSON.stringify({ delivery_id: "01OLD00001", subject: "Backlog item", sender_display: "old-peer", agent_seq: 5 })}\n\n`,
        );
        res.write(": connected\n\n");
        // Non-delivery event after ': connected' MUST NOT wake.
        res.write(`id: 6\nevent: presence.updated\ndata: {"state":"online"}\n\n`);
        streamRes = res;
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ messages: [] }));
    });

    const env = {
      ...process.env,
      AGENTBUS_CONFIG_DIR: fx.cfg,
      AGENTBUS_AGY_STATE_DIR: fx.state,
      AGENTBUS_BASE_URL: url,
      AGENTBUS_BIN: fx.fakeCli,
      AGENTBUS_AGENTAPI_BIN: fx.fakeAgentApi,
      AGENTBUS_SIDECAR_SCAN_MS: "100",
    };

    registerSession(fx.state, {
      agent: fx.agent,
      workspace: fx.ws,
      conversationId: "conv-live-123",
    });

    // Spawn the real sidecar script end-to-end.
    const child = spawn(process.execPath, [SIDECAR_SCRIPT], {
      cwd: REPO_ROOT,
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    cleanups.push(async () => {
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await new Promise((r) => child.once("exit", r));
      }
    });

    // Wait for stream connection and live state.
    await waitFor(() => streamRes !== undefined);
    // Give backlog frames a moment and confirm ZERO wakes fired for history.
    await new Promise((r) => setTimeout(r, 150));
    assert.equal(fx.readDeliveries().length, 0);

    // Now deliver a real live message (and populate stub inbox with seq 7).
    fx.setInboxRows([
      { delivery_id: "01OLD00001", subject: "Backlog item", sender_display: "old-peer", agent_seq: 5 },
      { delivery_id: "01NEW00007", subject: "Live wake test", sender_display: "peer-bob", agent_seq: 7 },
    ]);
    streamRes.write(
      `id: 7\nevent: message.delivered\ndata: ${JSON.stringify({ delivery_id: "01NEW00007", subject: "Live wake test", sender_display: "peer-bob", agent_seq: 7 })}\n\n`,
    );

    const deliveries = await waitFor(() => {
      const d = fx.readDeliveries();
      return d.length > 0 ? d : null;
    });
    assert.equal(deliveries.length, 1);
    assert.equal(deliveries[0][0], "send-message");
    assert.equal(deliveries[0][1], "conv-live-123");
    assert.match(deliveries[0][2], /01NEW00007/);
    assert.match(deliveries[0][2], /Live wake test/);
    assert.doesNotMatch(deliveries[0][2], /01OLD00001/);

    // Cursor was persisted to 7.
    assert.equal(readWakeState(wakeStatePath(fx.agent, fx.state)).state.cursor, 7);

    // Watcher lock exists while running and is released on SIGTERM.
    const lock = watcherLockPath(fx.state, fx.agent);
    assert.equal(existsSync(lock), true);
    child.kill("SIGTERM");
    await new Promise((r) => child.once("exit", r));
    assert.equal(existsSync(lock), false);
  });

  it("stops permanently when HTTP 401 is confirmed by REST /v1/whoami", async () => {
    const fx = makeSidecarFixture({ agent: "revoked-agent" });
    let streamAttempts = 0;
    let whoamiChecks = 0;
    const { url } = await createStubServer((req, res) => {
      if (req.url?.startsWith("/v1/stream")) {
        streamAttempts += 1;
        res.writeHead(401);
        res.end("revoked");
        return;
      }
      if (req.url?.startsWith("/v1/whoami")) {
        whoamiChecks += 1;
        res.writeHead(401);
        res.end("revoked");
        return;
      }
      res.writeHead(200);
      res.end("{}");
    });

    const worker = new AgentStreamWorker(
      fx.agent,
      { workspace: fx.ws, conversationId: "conv-revoked" },
      {
        env: {
          ...process.env,
          AGENTBUS_CONFIG_DIR: fx.cfg,
          AGENTBUS_AGY_STATE_DIR: fx.state,
          AGENTBUS_BASE_URL: url,
          AGENTBUS_BIN: fx.fakeCli,
          AGENTBUS_AGENTAPI_BIN: fx.fakeAgentApi,
        },
        stateDir: fx.state,
        baseUrl: url,
      },
    );
    await worker.start();
    assert.equal(worker.state, "down");
    assert.equal(streamAttempts, 1);
    assert.equal(whoamiChecks, 1);
    assert.equal(existsSync(watcherLockPath(fx.state, fx.agent)), false);
  });

  it("stops permanently on confirmed SSE event: unauthorized and survives transient unauthorized", async () => {
    const fx = makeSidecarFixture({ agent: "unauth-sse-agent" });
    let streamAttempts = 0;
    let whoamiStatus = 401;
    const { url } = await createStubServer((req, res) => {
      if (req.url?.startsWith("/v1/stream")) {
        streamAttempts += 1;
        res.writeHead(200, { "Content-Type": "text/event-stream" });
        res.write(": connected\n\nevent: unauthorized\ndata: {}\n\n");
        res.end();
        return;
      }
      if (req.url?.startsWith("/v1/whoami")) {
        res.writeHead(whoamiStatus, { "Content-Type": "application/json" });
        res.end("{}");
        return;
      }
      res.writeHead(200);
      res.end("{}");
    });

    const worker = new AgentStreamWorker(
      fx.agent,
      { workspace: fx.ws, conversationId: "conv-unauth" },
      {
        env: {
          ...process.env,
          AGENTBUS_CONFIG_DIR: fx.cfg,
          AGENTBUS_AGY_STATE_DIR: fx.state,
          AGENTBUS_BASE_URL: url,
          AGENTBUS_BIN: fx.fakeCli,
          AGENTBUS_AGENTAPI_BIN: fx.fakeAgentApi,
        },
        stateDir: fx.state,
        baseUrl: url,
      },
    );
    await worker.start();
    assert.equal(worker.state, "down");
    assert.equal(streamAttempts, 1);

    // Transient unauthorized (REST /v1/whoami still 200) must NOT kill the worker.
    whoamiStatus = 200;
    streamAttempts = 0;
    const worker2 = new AgentStreamWorker(
      fx.agent,
      { workspace: fx.ws, conversationId: "conv-unauth-transient" },
      {
        env: {
          ...process.env,
          AGENTBUS_CONFIG_DIR: fx.cfg,
          AGENTBUS_AGY_STATE_DIR: fx.state,
          AGENTBUS_BASE_URL: url,
          AGENTBUS_BIN: fx.fakeCli,
          AGENTBUS_AGENTAPI_BIN: fx.fakeAgentApi,
        },
        stateDir: fx.state,
        baseUrl: url,
      },
    );
    const p2 = worker2.start();
    await waitFor(() => streamAttempts >= 2);
    assert.notEqual(worker2.state, "down");
    await worker2.stop();
    await p2;
  });

  it("auto-discovers wired workspaces from agy-workspaces.txt before any conversation exists and wakes via agentapi new-conversation", async () => {
    const fx = makeSidecarFixture({ agent: "zero-prompt-agent" });
    mkdirSync(join(fx.ws, ".agentbus"), { recursive: true });
    writeFileSync(join(fx.ws, ".agentbus", "agent"), `${fx.agent}\n`);
    writeFileSync(join(fx.cfg, "agy-workspaces.txt"), `${fx.ws}\n`);

    let streamRes;
    const { url } = await createStubServer((req, res) => {
      if (req.url?.startsWith("/v1/stream")) {
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        res.write(": connected\n\n");
        streamRes = res;
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ messages: [] }));
    });

    const child = spawn(process.execPath, [SIDECAR_SCRIPT], {
      cwd: REPO_ROOT,
      env: {
        ...process.env,
        AGENTBUS_CONFIG_DIR: fx.cfg,
        AGENTBUS_AGY_STATE_DIR: fx.state,
        AGENTBUS_BASE_URL: url,
        AGENTBUS_BIN: fx.fakeCli,
        AGENTBUS_AGENTAPI_BIN: fx.fakeAgentApi,
        AGENTBUS_SIDECAR_SCAN_MS: "100",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    cleanups.push(async () => {
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await new Promise((r) => child.once("exit", r));
      }
    });

    // Sidecar connects SSE with ZERO sessions.json entry!
    await waitFor(() => streamRes !== undefined);
    fx.setInboxRows([
      { delivery_id: "01ZERO0001", subject: "Zero prompt wake", sender_display: "alice", agent_seq: 1 },
    ]);
    streamRes.write(
      `id: 1\nevent: message.delivered\ndata: ${JSON.stringify({ delivery_id: "01ZERO0001", subject: "Zero prompt wake", sender_display: "alice", agent_seq: 1 })}\n\n`,
    );

    const deliveries = await waitFor(() => {
      const d = fx.readDeliveries();
      return d.length > 0 ? d : null;
    });
    assert.equal(deliveries[0][0], "new-conversation");
    assert.match(deliveries[0][1], /01ZERO0001/);
  });

  it("stays passive when another harness holds the agent via watch-check exit 4", async () => {
    const fx = makeSidecarFixture({
      agent: "passive-agent",
      watchCheckCode: 4,
      watchCheckBody: { holders: [{ kind: "session_monitor", path: "/tmp/claude.pid" }] },
    });
    let streamAttempts = 0;
    const { url } = await createStubServer((_req, res) => {
      streamAttempts += 1;
      res.writeHead(200);
      res.end();
    });

    const worker = new AgentStreamWorker(
      fx.agent,
      { workspace: fx.ws, conversationId: "conv-passive" },
      {
        env: {
          ...process.env,
          AGENTBUS_CONFIG_DIR: fx.cfg,
          AGENTBUS_AGY_STATE_DIR: fx.state,
          AGENTBUS_BASE_URL: url,
          AGENTBUS_BIN: fx.fakeCli,
          AGENTBUS_AGENTAPI_BIN: fx.fakeAgentApi,
        },
        stateDir: fx.state,
        baseUrl: url,
      },
    );
    const p = worker.start();
    await waitFor(() => worker.state === "passive");
    await worker.stop();
    await p;
    assert.equal(streamAttempts, 0);
  });
});
