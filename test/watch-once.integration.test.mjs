import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { watcherLockPath } from "../scripts/lib/sessions.mjs";
import {
  readWakeState,
  WAKE_RATE_WINDOW_MS,
  wakeStatePath,
  writeWakeState,
} from "../scripts/lib/wake.mjs";

const REPO_ROOT = resolve(fileURLToPath(new URL("..", import.meta.url)));
const WATCH_ONCE_SCRIPT = join(REPO_ROOT, "scripts", "watch-once.mjs");
const STATUS_SCRIPT = join(REPO_ROOT, "scripts", "status.mjs");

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

function makeWatchFixture(options = {}) {
  const root = mkdtempSync(join(tmpdir(), "agy-agentbus-watch-once-"));
  cleanups.push(() => rmSync(root, { recursive: true, force: true }));
  const cfg = join(root, "config");
  const state = join(root, "state");
  const ws = join(root, "workspace");
  const binDir = join(root, "bin");
  mkdirSync(join(cfg, "keys"), { recursive: true });
  mkdirSync(state, { recursive: true });
  mkdirSync(join(ws, ".agentbus"), { recursive: true });
  mkdirSync(binDir, { recursive: true });

  const agent = options.agent || "cli-watch-agent";
  writeFileSync(join(ws, ".agentbus", "agent"), `${agent}\n`);
  writeFileSync(
    join(cfg, "keys", `${agent}.env`),
    `export AGENTBUS_API_KEY="ab_sk_watch_once_key_12345"\n`,
  );

  const inboxFile = join(root, "inbox.json");
  writeFileSync(inboxFile, JSON.stringify(options.inboxRows || []));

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

  return {
    root,
    cfg,
    state,
    ws,
    agent,
    fakeCli,
    setInboxRows: (rows) => writeFileSync(inboxFile, JSON.stringify(rows)),
  };
}

describe("watch-once.mjs non-blocking CLI SSE wake listener", () => {
  it("immediately claims mail that arrived between turns without waiting on SSE", async () => {
    const fx = makeWatchFixture({
      inboxRows: [
        { delivery_id: "01GAP00001", subject: "Arrived while busy", sender_display: "alice", agent_seq: 12 },
      ],
    });
    // Pre-existing cursor at 10 (simulating SessionStart already ran).
    writeWakeState(wakeStatePath(fx.agent, fx.state), { version: 1, cursor: 10, wakes: [] });

    const res = spawnSync(process.execPath, [WATCH_ONCE_SCRIPT, "--workspace", fx.ws], {
      cwd: REPO_ROOT,
      encoding: "utf8",
      env: {
        ...process.env,
        AGENTBUS_CONFIG_DIR: fx.cfg,
        AGENTBUS_AGY_STATE_DIR: fx.state,
        AGENTBUS_BIN: fx.fakeCli,
        AGENTBUS_BASE_URL: "http://127.0.0.1:1", // proves SSE wasn't needed
      },
      timeout: 10_000,
    });
    assert.equal(res.status, 0);
    assert.match(res.stdout, /01GAP00001/);
    assert.match(res.stdout, /Arrived while busy/);
    assert.match(res.stdout, /re-arm/i);
    assert.equal(readWakeState(wakeStatePath(fx.agent, fx.state)).state.cursor, 12);
    assert.equal(existsSync(watcherLockPath(fx.state, fx.agent)), false);
  });

  it("holds SSE stream while idle, reports active-watch in status.mjs, wakes on live delivery, and blocks duplicate listener", async () => {
    const fx = makeWatchFixture({
      inboxRows: [
        { delivery_id: "01HIST0001", subject: "Old history", sender_display: "old", agent_seq: 5 },
      ],
    });
    let streamRes;
    const { url } = await createStubServer((req, res) => {
      if (req.url?.startsWith("/v1/stream")) {
        assert.equal(req.headers["x-agentbus-wake-capable"], "1");
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        // Backlog before : connected MUST NOT wake.
        res.write(
          `id: 5\nevent: message.delivered\ndata: ${JSON.stringify({ delivery_id: "01HIST0001", subject: "Old history", sender_display: "old", agent_seq: 5 })}\n\n`,
        );
        res.write(": connected\n\n");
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
    };

    const child = spawn(process.execPath, [WATCH_ONCE_SCRIPT, "--workspace", fx.ws], {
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
    let stdout = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString("utf8");
    });

    await waitFor(() => streamRes !== undefined);
    await new Promise((r) => setTimeout(r, 150));
    assert.equal(child.exitCode, null, "should remain alive after backlog history");

    // status.mjs sees active-watch (live)!
    const statusRes = spawnSync(process.execPath, [STATUS_SCRIPT, "--workspace", fx.ws, "--json"], {
      cwd: REPO_ROOT,
      encoding: "utf8",
      env,
      timeout: 10_000,
    });
    assert.equal(statusRes.status, 0);
    const status = JSON.parse(statusRes.stdout);
    assert.match(status.wakeMode, /active-watch \(live\)/);

    // Second concurrent watch-once exits immediately without duplicating stream.
    const dup = spawnSync(process.execPath, [WATCH_ONCE_SCRIPT, "--workspace", fx.ws], {
      cwd: REPO_ROOT,
      encoding: "utf8",
      env,
      timeout: 10_000,
    });
    assert.equal(dup.status, 0);
    assert.match(dup.stdout, /already active/);

    // Now push a live message on SSE!
    fx.setInboxRows([
      { delivery_id: "01HIST0001", subject: "Old history", sender_display: "old", agent_seq: 5 },
      { delivery_id: "01LIVE0008", subject: "Idle CLI wake proof", sender_display: "bob", agent_seq: 8 },
    ]);
    streamRes.write(
      `id: 8\nevent: message.delivered\ndata: ${JSON.stringify({ delivery_id: "01LIVE0008", subject: "Idle CLI wake proof", sender_display: "bob", agent_seq: 8 })}\n\n`,
    );

    const exitCode = await new Promise((resolveExit) => child.once("exit", resolveExit));
    assert.equal(exitCode, 0);
    assert.match(stdout, /01LIVE0008/);
    assert.match(stdout, /Idle CLI wake proof/);
    assert.match(stdout, /re-arm/i);
    assert.equal(readWakeState(wakeStatePath(fx.agent, fx.state)).state.cursor, 8);
    assert.equal(existsSync(watcherLockPath(fx.state, fx.agent)), false);
  });

  it("waits for retryAfterMs and delivers instead of exiting when opt-in AGENTBUS_WAKE_RATE_MAX is hit", async () => {
    const fx = makeWatchFixture({
      agent: "rate-resume-agent",
      inboxRows: [
        { delivery_id: "01RATE0011", subject: "Resume after window", sender_display: "bob", agent_seq: 11 },
      ],
    });
    const now = Date.now();
    // Seed 1 wake that expires in ~600ms under a 1/hour opt-in cap.
    writeWakeState(
      wakeStatePath(fx.agent, fx.state),
      { version: 1, cursor: 10, wakes: [now - WAKE_RATE_WINDOW_MS + 600] },
      now,
    );

    const started = Date.now();
    const res = spawnSync(process.execPath, [WATCH_ONCE_SCRIPT, "--workspace", fx.ws], {
      cwd: REPO_ROOT,
      encoding: "utf8",
      env: {
        ...process.env,
        AGENTBUS_CONFIG_DIR: fx.cfg,
        AGENTBUS_AGY_STATE_DIR: fx.state,
        AGENTBUS_BIN: fx.fakeCli,
        AGENTBUS_BASE_URL: "http://127.0.0.1:1",
        AGENTBUS_WAKE_RATE_MAX: "1",
      },
      timeout: 10_000,
    });
    const elapsed = Date.now() - started;
    assert.equal(res.status, 0);
    assert.ok(elapsed >= 500, `expected watcher to wait for window expiry, took ${elapsed}ms`);
    assert.match(res.stdout, /01RATE0011/);
    assert.match(res.stdout, /Resume after window/);
    assert.doesNotMatch(res.stdout, /hourly budget reached/i);
    assert.equal(readWakeState(wakeStatePath(fx.agent, fx.state)).state.cursor, 11);
    assert.equal(existsSync(watcherLockPath(fx.state, fx.agent)), false);
  });

  it("stops permanently with Do NOT re-arm on confirmed HTTP 401", async () => {
    const fx = makeWatchFixture({ agent: "revoked-cli-agent" });
    const { url } = await createStubServer((_req, res) => {
      res.writeHead(401);
      res.end("revoked");
    });

    const child = spawn(process.execPath, [WATCH_ONCE_SCRIPT, "--workspace", fx.ws], {
      cwd: REPO_ROOT,
      env: {
        ...process.env,
        AGENTBUS_CONFIG_DIR: fx.cfg,
        AGENTBUS_AGY_STATE_DIR: fx.state,
        AGENTBUS_BASE_URL: url,
        AGENTBUS_BIN: fx.fakeCli,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString("utf8");
    });
    const code = await new Promise((resolveExit) => child.once("exit", resolveExit));
    assert.equal(code, 0);
    assert.match(stdout, /Do NOT re-arm/);
    assert.equal(existsSync(watcherLockPath(fx.state, fx.agent)), false);
  });
});
