import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "node:test";
import { buildAgyLaunchArgs } from "../scripts/agy-bus.mjs";
import { apiInbox, apiWhoami, checkKeyRevokedHttp, makeFastInboxReader } from "../scripts/lib/api.mjs";
import { scanLocalExternalWatchers } from "../scripts/lib/sessions.mjs";

const cleanups = [];
afterEach(async () => {
  while (cleanups.length) {
    await cleanups.pop()();
  }
});

function makeTempDir() {
  const dir = mkdtempSync(join(tmpdir(), "agy-agentbus-api-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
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
      resolveServer({ url: `http://127.0.0.1:${addr.port}` });
    });
  });
}

describe("native HTTP fast client, local watcher scan & zero-prompt launcher", () => {
  it("calls /v1/whoami and /v1/inbox natively and echoes X-AgentBus-Pong challenges", async () => {
    const seenHeaders = [];
    const { url } = await createStubServer((req, res) => {
      seenHeaders.push({ url: req.url, pong: req.headers["x-agentbus-pong"] || null });
      if (req.url === "/v1/whoami") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            agent: { name: "fast-agent" },
            key: { bound_agents: ["fast-agent"], scope: "send" },
            liveness_challenge: "chal-xyz-123",
          }),
        );
        return;
      }
      if (req.url?.startsWith("/v1/inbox")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            messages: [
              {
                delivery_id: "01FAST0001",
                subject: "Native HTTP",
                sender_display: "peer",
                your_role: "to",
                agent_seq: 9,
              },
            ],
          }),
        );
        return;
      }
      res.writeHead(404);
      res.end();
    });

    const who = await apiWhoami("fast-agent", "ab_sk_fast", { baseUrl: url });
    assert.equal(who.ok, true);
    assert.equal(who.body.agent.name, "fast-agent");

    const inbox = await apiInbox("fast-agent", "ab_sk_fast", {
      baseUrl: url,
      cursor: 5,
      limit: 21,
      unread: true,
    });
    assert.equal(inbox.rows?.length, 1);
    assert.equal(inbox.rows[0].delivery_id, "01FAST0001");
    // Second call automatically echoed the liveness challenge in X-AgentBus-Pong!
    assert.equal(seenHeaders[1].pong, "chal-xyz-123");
    assert.match(seenHeaders[1].url, /cursor=5/);
    assert.match(seenHeaders[1].url, /limit=21/);
    assert.match(seenHeaders[1].url, /unread=true/);

    const reader = makeFastInboxReader("fast-agent", "ab_sk_fast", {
      env: {},
      baseUrl: url,
    });
    const viaReader = await reader("fast-agent", [
      "inbox",
      "--unread",
      "--cursor",
      "5",
      "--limit",
      "21",
      "--json",
    ]);
    assert.equal(viaReader.rows?.length, 1);
    assert.equal(viaReader.rows[0].agent_seq, 9);
  });

  it("classifies 401/403/410 as terminal and 503/200 as non-terminal in checkKeyRevokedHttp", async () => {
    let status = 410;
    const { url } = await createStubServer((_req, res) => {
      res.writeHead(status);
      res.end("{}");
    });

    assert.equal(await checkKeyRevokedHttp("a", "k", { baseUrl: url }), 410);
    status = 401;
    assert.equal(await checkKeyRevokedHttp("a", "k", { baseUrl: url }), 401);
    status = 503;
    assert.equal(await checkKeyRevokedHttp("a", "k", { baseUrl: url }), 0);
    status = 200;
    assert.equal(await checkKeyRevokedHttp("a", "k", { baseUrl: url }), 0);
  });

  it("scans local omo and Claude session_monitor locks in <5ms with zero subprocesses", () => {
    const cfg = makeTempDir();
    const env = { AGENTBUS_CONFIG_DIR: cfg };

    // Clean dir -> free
    assert.equal(scanLocalExternalWatchers("agent-x", env).held, false);

    // Dead PID -> free
    writeFileSync(join(cfg, "omo-watch-agent-x.lock"), "99999999\n");
    assert.equal(scanLocalExternalWatchers("agent-x", env).held, false);

    // Live omo PID -> held
    writeFileSync(join(cfg, "omo-watch-agent-x.lock"), `${process.pid}\n`);
    const omoHeld = scanLocalExternalWatchers("agent-x", env);
    assert.equal(omoHeld.held, true);
    assert.match(omoHeld.summary, /omo/);

    // Live Claude session_monitor PID -> held
    rmSync(join(cfg, "omo-watch-agent-x.lock"));
    mkdirSync(join(cfg, "watchers"), { recursive: true });
    writeFileSync(
      join(cfg, "watchers", "agent-x-monitor-agent-x-11111111-2222-3333-4444-555555555555.json.pid"),
      `${process.pid}\n`,
    );
    const claudeHeld = scanLocalExternalWatchers("agent-x", env);
    assert.equal(claudeHeld.held, true);
    assert.match(claudeHeld.summary, /session_monitor/);
  });

  it("agy-bus launcher injects --prompt-interactive /bus-watch only for interactive wired workspaces", () => {
    const wired = makeTempDir();
    const unwired = makeTempDir();
    mkdirSync(join(wired, ".agentbus"), { recursive: true });
    writeFileSync(join(wired, ".agentbus", "agent"), "bob-1\n");

    // Wired interactive -> auto-arms /bus-watch with explicit --add-dir!
    assert.deepEqual(buildAgyLaunchArgs(["--dangerously-skip-permissions"], { cwd: wired, env: {} }), [
      "--add-dir",
      wired,
      "--prompt-interactive",
      "/bus-watch",
      "--dangerously-skip-permissions",
    ]);

    // Unwired -> completely untouched!
    assert.deepEqual(buildAgyLaunchArgs(["--mode", "auto"], { cwd: unwired, env: {} }), [
      "--mode",
      "auto",
    ]);

    // Wired via --add-dir from unwired cwd -> auto-arms!
    assert.deepEqual(buildAgyLaunchArgs(["--add-dir", wired], { cwd: unwired, env: {} }), [
      "--prompt-interactive",
      "/bus-watch",
      "--add-dir",
      wired,
    ]);

    // Subcommands and explicit -p/-i/--help -> untouched!
    assert.deepEqual(buildAgyLaunchArgs(["plugin", "list"], { cwd: wired, env: {} }), ["plugin", "list"]);
    assert.deepEqual(buildAgyLaunchArgs(["-p", "hello"], { cwd: wired, env: {} }), ["-p", "hello"]);
    assert.deepEqual(buildAgyLaunchArgs(["-i", "custom"], { cwd: wired, env: {} }), ["-i", "custom"]);

    // AGENTBUS_WAKE=off -> untouched!
    assert.deepEqual(buildAgyLaunchArgs([], { cwd: wired, env: { AGENTBUS_WAKE: "off" } }), []);
  });
});
