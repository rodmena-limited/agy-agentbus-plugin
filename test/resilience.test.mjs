import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "node:test";
import {
  apiInbox,
  apiWhoami,
  checkCircuitBreaker,
  resetCircuitBreaker,
} from "../scripts/lib/api.mjs";
import { loadWatcherBackoff, watcherBackoffPath } from "../scripts/lib/sse.mjs";
import { wakeStatePath } from "../scripts/lib/wake.mjs";
import { AgentStreamWorker } from "../scripts/sidecar-wake.mjs";
import { runWatchOnce } from "../scripts/watch-once.mjs";

const tempDirs = [];
const servers = [];

function makeEnvFixture(agent = "commuter-1", key = "ab_sk_commuter_initial") {
  const root = mkdtempSync(join(tmpdir(), "agy-agentbus-resilience-"));
  tempDirs.push(root);
  const ws = join(root, "ws");
  const cfg = join(root, "cfg");
  const state = join(root, "state");
  mkdirSync(join(ws, ".agentbus"), { recursive: true });
  mkdirSync(join(cfg, "keys"), { recursive: true });
  mkdirSync(state, { recursive: true });
  writeFileSync(join(ws, ".agentbus", "agent"), `${agent}\n`);
  writeFileSync(join(cfg, "keys", `${agent}.env`), `export AGENTBUS_API_KEY="${key}"\n`);
  const env = {
    ...process.env,
    AGENTBUS_CONFIG_DIR: cfg,
    AGENTBUS_AGY_STATE_DIR: state,
    AGENTBUS_AGENT: "",
    AGENTBUS_API_KEY: "",
    AGENTBUS_BIN: "",
    AGENTBUS_WAKE: "",
    AGENTBUS_AGY_FORCE_CLI: "",
    AGENTBUS_SDK_RESILIENCE: "",
  };
  return { root, ws, cfg, state, env, agent, key };
}

async function waitFor(pred, timeoutMs = 4_000, stepMs = 20) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (pred()) return;
    await new Promise((r) => setTimeout(r, stepMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

afterEach(async () => {
  while (servers.length) {
    const s = servers.pop();
    await new Promise((r) => s.close(r));
  }
  while (tempDirs.length) {
    rmSync(tempDirs.pop(), { recursive: true, force: true });
  }
});

describe("R7 resilience: retry, persisted circuit breaker, offline/Tube recovery & proxy fallbacks", () => {
  it("retries transient 5xx and transport drops with backoff, never retries definitive 4xx", async () => {
    const fx = makeEnvFixture();
    let calls = 0;
    const flakyFetch = async () => {
      calls += 1;
      if (calls === 1) throw new Error("ECONNRESET");
      if (calls === 2) return new Response("bad gateway", { status: 502 });
      return new Response(
        JSON.stringify({
          key: { bound_agents: [fx.agent], scope: "send" },
          liveness_challenge: "chal-retry-ok",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };

    const res = await apiWhoami(fx.agent, fx.key, {
      env: fx.env,
      stateDir: fx.state,
      baseUrl: "http://127.0.0.1:9999",
      fetchImpl: flakyFetch,
      minDelayMs: 5,
      maxDelayMs: 20,
      maxRetries: 3,
    });
    assert.equal(res.ok, true);
    assert.equal(res.attempts, 3);
    assert.equal(calls, 3);

    // Definitive 4xx (401, 403, 404, 409, 410, 429) MUST NOT retry.
    for (const code of [401, 403, 404, 409, 410, 429]) {
      let count = 0;
      const r4 = await apiWhoami(fx.agent, fx.key, {
        env: fx.env,
        stateDir: fx.state,
        baseUrl: "http://127.0.0.1:9999",
        fetchImpl: async () => {
          count += 1;
          return new Response(JSON.stringify({ detail: "refused" }), { status: code });
        },
        minDelayMs: 5,
        maxRetries: 3,
      });
      assert.equal(r4.status, code);
      assert.equal(count, 1, `HTTP ${code} must never be retried`);
    }
  });

  it("opens cross-process circuit breaker on repeated outages, fails fast, and closes via half-open", async () => {
    const fx = makeEnvFixture();
    const baseUrl = "http://127.0.0.1:19991";
    const env = {
      ...fx.env,
      AGENTBUS_SDK_CB_FAILURE_LIMIT: "2",
      AGENTBUS_SDK_CB_SUCCESS_LIMIT: "2",
      AGENTBUS_SDK_CB_COOLDOWN: "1",
    };

    let now = 100_000;
    let fetchCalls = 0;
    const downFetch = async () => {
      fetchCalls += 1;
      throw new Error("ENETUNREACH (on the Tube)");
    };

    // 2 post-retry failures open the breaker (each call retries once internally,
    // but counts as ONE failure to the breaker).
    for (let i = 0; i < 2; i++) {
      const r = await apiWhoami(fx.agent, fx.key, {
        env,
        stateDir: fx.state,
        baseUrl,
        fetchImpl: downFetch,
        maxRetries: 1,
        minDelayMs: 1,
        nowFn: () => now,
      });
      assert.equal(r.ok, false);
      assert.equal(r.circuitOpen, undefined);
    }
    assert.equal(fetchCalls, 4);

    // Breaker is OPEN: subsequent call fails fast with ZERO network calls.
    const blocked = await apiInbox(fx.agent, fx.key, {
      env,
      stateDir: fx.state,
      baseUrl,
      fetchImpl: downFetch,
      nowFn: () => now + 200,
    });
    assert.equal(blocked.rows, null);
    assert.equal(blocked.circuitOpen, true);
    assert.equal(fetchCalls, 4, "circuit-open call must issue zero fetch attempts");

    // Definitive 401 while closed must NOT open the breaker.
    resetCircuitBreaker(fx.state, baseUrl);
    for (let i = 0; i < 5; i++) {
      await apiWhoami(fx.agent, fx.key, {
        env,
        stateDir: fx.state,
        baseUrl,
        fetchImpl: async () => new Response("{}", { status: 401 }),
        nowFn: () => now,
      });
    }
    assert.equal(checkCircuitBreaker(fx.state, baseUrl, env, now).allowed, true);

    // Trip breaker again, advance past cooldown, verify half-open -> closed after 2 successes.
    for (let i = 0; i < 2; i++) {
      await apiWhoami(fx.agent, fx.key, {
        env,
        stateDir: fx.state,
        baseUrl,
        fetchImpl: downFetch,
        maxRetries: 0,
        nowFn: () => now,
      });
    }
    assert.equal(checkCircuitBreaker(fx.state, baseUrl, env, now + 500).allowed, false);

    // After 1s cooldown, Wi-Fi returns -> 2 consecutive successes close the breaker.
    const okFetch = async () =>
      new Response(JSON.stringify({ messages: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    const probe1 = await apiInbox(fx.agent, fx.key, {
      env,
      stateDir: fx.state,
      baseUrl,
      fetchImpl: okFetch,
      nowFn: () => now + 1_500,
    });
    assert.deepEqual(probe1.rows, []);
    const probe2 = await apiInbox(fx.agent, fx.key, {
      env,
      stateDir: fx.state,
      baseUrl,
      fetchImpl: okFetch,
      nowFn: () => now + 1_600,
    });
    assert.deepEqual(probe2.rows, []);
    const gate = checkCircuitBreaker(fx.state, baseUrl, env, now + 1_700);
    assert.equal(gate.allowed, true);
    assert.equal(gate.halfOpen, false);
  });

  it("persists liveness_challenge in stateDir and echoes X-AgentBus-Pong on the next call", async () => {
    const fx = makeEnvFixture("pong-agent");
    const seenPongs = [];
    const fetchStub = async (url, init) => {
      seenPongs.push(init.headers["X-AgentBus-Pong"] || null);
      if (url.includes("/v1/whoami")) {
        return new Response(
          JSON.stringify({
            key: { bound_agents: ["pong-agent"], scope: "send" },
            liveness_challenge: "chal-disk-handoff-77",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(JSON.stringify({ messages: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };

    await apiWhoami("pong-agent", fx.key, {
      env: fx.env,
      stateDir: fx.state,
      baseUrl: "http://127.0.0.1:19992",
      fetchImpl: fetchStub,
    });
    await apiInbox("pong-agent", fx.key, {
      env: fx.env,
      stateDir: fx.state,
      baseUrl: "http://127.0.0.1:19992",
      fetchImpl: fetchStub,
    });
    assert.deepEqual(seenPongs, [null, "chal-disk-handoff-77"]);
  });

  it("watch-once survives completely offline startup (Tube), self-heals cursor seed when online, and wakes", async () => {
    const fx = makeEnvFixture("tube-start");
    let online = false;
    let streamCount = 0;
    let activeStream = null;
    const inbox = [
      {
        delivery_id: "01OLDHISTORY0001",
        subject: "Old history",
        sender_display: "alice",
        agent_seq: 5,
      },
    ];

    const srv = createServer((req, res) => {
      if (!online) {
        req.socket.destroy();
        return;
      }
      if (req.url === "/v1/whoami") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ key: { bound_agents: [fx.agent], scope: "send" } }));
        return;
      }
      if (req.url.startsWith("/v1/inbox")) {
        const u = new URL(req.url, "http://127.0.0.1");
        const cursor = Number(u.searchParams.get("cursor") || "0");
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ messages: inbox.filter((m) => m.agent_seq > cursor) }));
        return;
      }
      if (req.url === "/v1/stream") {
        streamCount += 1;
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        res.write(": connected\n\n");
        activeStream = res;
        return;
      }
      res.writeHead(404).end();
    });
    servers.push(srv);
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;
    fx.env.AGENTBUS_BASE_URL = baseUrl;

    const ac = new AbortController();
    const promise = runWatchOnce({
      workspace: fx.ws,
      env: fx.env,
      signal: ac.signal,
      backoffLadder: [40, 60, 80],
    });

    // Wait until at least one offline backoff failure is persisted.
    await waitFor(() => loadWatcherBackoff(fx.state, fx.agent).failures >= 1);

    // Exit the Tube -> bring network online!
    online = true;
    await waitFor(() => streamCount >= 1 && activeStream !== null);

    // Wait for deferred cursor seeding to heal and write cursor 5 (history must NOT wake!).
    await waitFor(() => {
      try {
        const st = JSON.parse(readFileSync(wakeStatePath(fx.agent, fx.state), "utf8"));
        return st.cursor === 5;
      } catch {
        return false;
      }
    });

    // Now deliver fresh message #6 -> must wake cleanly!
    const fresh = {
      delivery_id: "01POSTTUBE000006",
      subject: "Back online!",
      sender_display: "alice",
      agent_seq: 6,
      your_role: "to",
    };
    inbox.push(fresh);
    activeStream.write(`id: 6\nevent: message.delivered\ndata: ${JSON.stringify(fresh)}\n\n`);

    const result = await promise;
    assert.equal(result.status, "delivered");
    assert.match(result.output, /01POSTTUBE000006/);
    assert.doesNotMatch(result.output, /01OLDHISTORY0001/);
  });

  it("watch-once does NOT reset backoff on accept-then-drop proxy (issuedb #27) and resets after healthyMs", async () => {
    const fx = makeEnvFixture("proxy-drop");
    let connects = 0;
    let stayHealthy = false;
    let activeStream = null;

    const srv = createServer((req, res) => {
      if (req.url === "/v1/whoami") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ key: { bound_agents: [fx.agent], scope: "send" } }));
        return;
      }
      if (req.url.startsWith("/v1/inbox")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ messages: [] }));
        return;
      }
      if (req.url === "/v1/stream") {
        connects += 1;
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        res.write(": connected\n\n");
        if (!stayHealthy) {
          // Accept HTTP 200 then drop immediately (< healthyMs)!
          setTimeout(() => res.end(), 10);
        } else {
          activeStream = res;
        }
        return;
      }
      res.writeHead(404).end();
    });
    servers.push(srv);
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    fx.env.AGENTBUS_BASE_URL = `http://127.0.0.1:${srv.address().port}`;

    const ac = new AbortController();
    const promise = runWatchOnce({
      workspace: fx.ws,
      env: fx.env,
      signal: ac.signal,
      healthyMs: 120,
      backoffLadder: [30, 40, 50],
    });

    // After 3 quick accept-then-drops, persisted failures MUST climb to >= 3 (never reset to 0 on bare 200).
    await waitFor(() => loadWatcherBackoff(fx.state, fx.agent).failures >= 3);
    assert.ok(connects >= 3);

    // Now allow the stream to stay open past healthyMs (120ms) and send a keepalive.
    stayHealthy = true;
    await waitFor(() => activeStream !== null);
    await new Promise((r) => setTimeout(r, 150));
    activeStream.write(": keepalive\n\n");

    await waitFor(() => loadWatcherBackoff(fx.state, fx.agent).failures === 0);
    ac.abort();
    activeStream.end();
    const result = await promise;
    assert.equal(result.status, "aborted");
    assert.equal(JSON.parse(readFileSync(watcherBackoffPath(fx.state, fx.agent), "utf8")).failures, 0);
  });

  it("delivers mail via opportunistic HTTP drain when corporate proxy blocks SSE (watch-once & sidecar)", async () => {
    const fx = makeEnvFixture("sse-blocked");
    const inbox = [];
    let streamAttempts = 0;

    const srv = createServer((req, res) => {
      if (req.url === "/v1/whoami") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ key: { bound_agents: [fx.agent], scope: "send" } }));
        return;
      }
      if (req.url.startsWith("/v1/inbox")) {
        const u = new URL(req.url, "http://127.0.0.1");
        const cursor = Number(u.searchParams.get("cursor") || "0");
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ messages: inbox.filter((m) => m.agent_seq > cursor) }));
        return;
      }
      if (req.url === "/v1/stream") {
        streamAttempts += 1;
        // Simulate a proxy that permanently breaks SSE with HTTP 502!
        res.writeHead(502).end("SSE blocked by proxy");
        if (streamAttempts === 1) {
          inbox.push({
            delivery_id: "01HTTPFALLBACK01",
            subject: "Delivered over REST fallback",
            sender_display: "bob",
            agent_seq: 1,
            your_role: "to",
          });
        }
        return;
      }
      res.writeHead(404).end();
    });
    servers.push(srv);
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    fx.env.AGENTBUS_BASE_URL = `http://127.0.0.1:${srv.address().port}`;

    const result = await runWatchOnce({
      workspace: fx.ws,
      env: fx.env,
      backoffLadder: [30, 50],
    });
    assert.equal(result.status, "delivered");
    assert.match(result.output, /01HTTPFALLBACK01/);
  });

  it("stops permanently on 409 agent_renamed and reloads rotated key seamlessly on unauthorized", async () => {
    // 1. 409 agent_renamed -> terminal stop with rename instruction.
    const fx1 = makeEnvFixture("old-name");
    const srv1 = createServer((req, res) => {
      if (req.url === "/v1/whoami") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ key: { bound_agents: ["old-name"], scope: "send" } }));
        return;
      }
      if (req.url.startsWith("/v1/inbox")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ messages: [] }));
        return;
      }
      if (req.url === "/v1/stream") {
        res.writeHead(409, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            code: "agent_renamed",
            previous_name: "old-name",
            current_name: "new-name",
          }),
        );
        return;
      }
      res.writeHead(404).end();
    });
    servers.push(srv1);
    await new Promise((r) => srv1.listen(0, "127.0.0.1", r));
    fx1.env.AGENTBUS_BASE_URL = `http://127.0.0.1:${srv1.address().port}`;

    const renamedRes = await runWatchOnce({ workspace: fx1.ws, env: fx1.env });
    assert.equal(renamedRes.status, "renamed");
    assert.match(renamedRes.output, /agentbus rename new-name --agent old-name/);

    // 2. Live key rotation on disk: old key receives unauthorized, new key on disk recovers!
    const fx2 = makeEnvFixture("rot-agent", "ab_sk_old_key_111");
    let validKey = "ab_sk_old_key_111";
    let connects = 0;
    const inbox = [];
    const srv2 = createServer((req, res) => {
      const auth = req.headers.authorization || "";
      const isOk = auth === `Bearer ${validKey}`;
      if (req.url === "/v1/whoami") {
        if (!isOk) {
          res.writeHead(401).end();
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ key: { bound_agents: ["rot-agent"], scope: "send" } }));
        return;
      }
      if (req.url.startsWith("/v1/inbox")) {
        if (!isOk) {
          res.writeHead(401).end();
          return;
        }
        const u = new URL(req.url, "http://127.0.0.1");
        const cursor = Number(u.searchParams.get("cursor") || "0");
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ messages: inbox.filter((m) => m.agent_seq > cursor) }));
        return;
      }
      if (req.url === "/v1/stream") {
        connects += 1;
        if (!isOk) {
          res.writeHead(401).end();
          return;
        }
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        res.write(": connected\n\n");
        if (connects === 1) {
          // Rotate key both on server and on disk, then emit unauthorized on old stream!
          validKey = "ab_sk_new_key_222";
          writeFileSync(
            join(fx2.cfg, "keys", "rot-agent.env"),
            `export AGENTBUS_API_KEY="${validKey}"\n`,
          );
          setTimeout(() => {
            res.write("event: unauthorized\ndata: {}\n\n");
          }, 30);
        } else {
          const msg = {
            delivery_id: "01ROTATEDKEY0001",
            subject: "After rotation",
            sender_display: "alice",
            agent_seq: 1,
            your_role: "to",
          };
          inbox.push(msg);
          setTimeout(() => {
            res.write(`id: 1\nevent: message.delivered\ndata: ${JSON.stringify(msg)}\n\n`);
          }, 30);
        }
        return;
      }
      res.writeHead(404).end();
    });
    servers.push(srv2);
    await new Promise((r) => srv2.listen(0, "127.0.0.1", r));
    fx2.env.AGENTBUS_BASE_URL = `http://127.0.0.1:${srv2.address().port}`;

    const rotRes = await runWatchOnce({
      workspace: fx2.ws,
      env: fx2.env,
      backoffLadder: [30, 50],
    });
    assert.equal(rotRes.status, "delivered");
    assert.match(rotRes.output, /01ROTATEDKEY0001/);
    assert.equal(connects, 2);
  });

  it("sidecar catches up mail that arrived during a mid-session Tube disconnect on reconnect", async () => {
    const fx = makeEnvFixture("sidecar-tube");
    const inbox = [
      { delivery_id: "01SIDECARINIT001", subject: "Initial", sender_display: "a", agent_seq: 1 },
    ];
    let streamAttempt = 0;
    const delivered = [];

    const srv = createServer((req, res) => {
      if (req.url === "/v1/whoami") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ key: { bound_agents: [fx.agent], scope: "send" } }));
        return;
      }
      if (req.url.startsWith("/v1/inbox")) {
        const u = new URL(req.url, "http://127.0.0.1");
        const cursor = Number(u.searchParams.get("cursor") || "0");
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ messages: inbox.filter((m) => m.agent_seq > cursor) }));
        return;
      }
      if (req.url === "/v1/stream") {
        streamAttempt += 1;
        if (streamAttempt === 1) {
          res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
          res.write(": connected\n\n");
          // Simulate sudden Tube disconnect after 40ms, and mail arriving while offline!
          setTimeout(() => {
            inbox.push({
              delivery_id: "01MISSEDONTUBE02",
              subject: "Arrived while on Tube",
              sender_display: "alice",
              agent_seq: 2,
              your_role: "to",
            });
            res.end();
          }, 40);
          return;
        }
        // Stream attempt 2: back online, NO new SSE push emitted for #2 (missed during outage)!
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        res.write(": connected\n\n");
        return;
      }
      res.writeHead(404).end();
    });
    servers.push(srv);
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));

    const worker = new AgentStreamWorker(
      fx.agent,
      { workspace: fx.ws, conversationId: "conv-tube-1" },
      {
        env: fx.env,
        stateDir: fx.state,
        baseUrl: `http://127.0.0.1:${srv.address().port}`,
        backoffLadder: [40, 60],
        run: async (bin, args) => {
          if (args[0] === "send-message") {
            delivered.push(args);
            return { code: 0, stdout: "", stderr: "" };
          }
          if (args[0] === "whoami") {
            return {
              code: 0,
              stdout: JSON.stringify({ key: { bound_agents: [fx.agent], scope: "send" } }),
              stderr: "",
            };
          }
          if (args[0] === "inbox") {
            const cur = Number(args[args.indexOf("--cursor") + 1] || "0");
            return {
              code: 0,
              stdout: JSON.stringify(inbox.filter((m) => m.agent_seq > cur)),
              stderr: "",
            };
          }
          return { code: 0, stdout: JSON.stringify({ holders: [] }), stderr: "" };
        },
      },
    );

    worker.start();
    try {
      await waitFor(() => delivered.length === 1);
      assert.equal(delivered[0][1], "conv-tube-1");
      assert.match(delivered[0][2], /01MISSEDONTUBE02/);
    } finally {
      await worker.stop();
    }
  });
});
