import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const REPO_ROOT = resolve(fileURLToPath(new URL("..", import.meta.url)));
const HOOK_SCRIPT = join(REPO_ROOT, "scripts", "hook.mjs");
const STATUS_SCRIPT = join(REPO_ROOT, "scripts", "status.mjs");

const tempDirs = [];
function makeFixture(options = {}) {
  const root = mkdtempSync(join(tmpdir(), "agy-agentbus-hooks-"));
  tempDirs.push(root);
  const ws = join(root, "workspace");
  const cfg = join(root, "config");
  const state = join(root, "state");
  const binDir = join(root, "bin");
  mkdirSync(ws, { recursive: true });
  mkdirSync(join(cfg, "keys"), { recursive: true });
  mkdirSync(state, { recursive: true });
  mkdirSync(binDir, { recursive: true });

  const agent = options.agent ?? "builder-1";
  if (agent) {
    mkdirSync(join(ws, ".agentbus"), { recursive: true });
    writeFileSync(join(ws, ".agentbus", "agent"), `${agent}\n`);
  }
  if (options.writeKey !== false && agent) {
    writeFileSync(
      join(cfg, "keys", `${agent}.env`),
      `export AGENTBUS_API_KEY="ab_sk_test_secret_123456"\nexport AGENTBUS_AGENT="${agent}"\n`,
    );
  }

  const stateJsonPath = join(root, "fake-state.json");
  const callsLogPath = join(root, "fake-calls.jsonl");
  const defaultState = {
    whoamiCode: 0,
    whoamiBody: { agent: { name: agent }, key: { bound_agents: [agent], scope: "send" } },
    watchCheckCode: 0,
    watchCheckBody: { holders: [] },
    inboxRows: [],
    sessionStartText: "",
    pendingText: "",
    guardDecision: "allow",
    guardReason: "permitted",
    guardCode: 0,
    guardCrash: false,
    ...options.fakeState,
  };
  writeFileSync(stateJsonPath, JSON.stringify(defaultState));
  writeFileSync(callsLogPath, "");

  const fakeCli = join(binDir, "agentbus");
  writeFileSync(
    fakeCli,
    `#!/usr/bin/env node
import { appendFileSync, readFileSync } from "node:fs";
const stateFile = ${JSON.stringify(stateJsonPath)};
const callsFile = ${JSON.stringify(callsLogPath)};
const st = JSON.parse(readFileSync(stateFile, "utf8"));
const args = process.argv.slice(2);
appendFileSync(callsFile, JSON.stringify({ bin: "agentbus", args, agent: process.env.AGENTBUS_AGENT || "", hasKey: Boolean(process.env.AGENTBUS_API_KEY) }) + "\\n");
if (args[0] === "whoami") {
  if (st.whoamiCode !== 0) process.exit(st.whoamiCode);
  process.stdout.write(JSON.stringify(st.whoamiBody));
  process.exit(0);
}
if (args[0] === "watch-check") {
  process.stdout.write(JSON.stringify(st.watchCheckBody));
  process.exit(st.watchCheckCode);
}
if (args[0] === "inbox") {
  const idx = args.indexOf("--cursor");
  const cursor = idx !== -1 ? Number(args[idx + 1] || "0") : 0;
  const rows = (st.inboxRows || []).filter((r) => (r.agent_seq || 0) > cursor);
  process.stdout.write(JSON.stringify(rows));
  process.exit(0);
}
process.exit(0);
`,
  );
  chmodSync(fakeCli, 0o755);

  const fakeHook = join(binDir, "agentbus-hook");
  writeFileSync(
    fakeHook,
    `#!/usr/bin/env node
import { appendFileSync, readFileSync } from "node:fs";
const stateFile = ${JSON.stringify(stateJsonPath)};
const callsFile = ${JSON.stringify(callsLogPath)};
const st = JSON.parse(readFileSync(stateFile, "utf8"));
const sub = process.argv[2] || "";
let stdin = "";
try { stdin = readFileSync(0, "utf8"); } catch {}
appendFileSync(callsFile, JSON.stringify({ bin: "agentbus-hook", sub, stdin, agent: process.env.AGENTBUS_AGENT || "" }) + "\\n");
if (sub === "session-start") {
  if (st.sessionStartText) process.stdout.write(st.sessionStartText + "\\n");
  process.exit(0);
}
if (sub === "pending") {
  if (st.pendingText) process.stdout.write(st.pendingText + "\\n");
  process.exit(0);
}
if (sub === "pre-tool-use") {
  if (st.guardCrash) {
    process.stderr.write("guard helper exploded\\n");
    process.exit(2);
  }
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: "PreToolUse",
      permissionDecision: st.guardDecision,
      permissionDecisionReason: st.guardReason,
    },
  }));
  process.exit(st.guardCode);
}
process.exit(0);
`,
  );
  chmodSync(fakeHook, 0o755);

  const baseEnv = {
    ...process.env,
    AGENTBUS_CONFIG_DIR: cfg,
    AGENTBUS_AGY_STATE_DIR: state,
    AGENTBUS_BIN: fakeCli,
    AGENTBUS_HOOK_BIN: fakeHook,
    AGENTBUS_AGENT: "",
    AGENTBUS_API_KEY: "",
    AGENTBUS_WAKE: "",
    AGENTBUS_AGY_STOP_WINDOW: "",
    AGENTBUS_REWAKE_WINDOW: "",
    AGENTBUS_AGY_OPT_IN_ONLY: "",
    AGENTBUS_AGY_ALLOW_ENV_AGENT: "",
  };

  function updateFakeState(patch) {
    const cur = JSON.parse(readFileSync(stateJsonPath, "utf8"));
    Object.assign(cur, patch);
    writeFileSync(stateJsonPath, JSON.stringify(cur));
  }

  function readFakeState() {
    const st = JSON.parse(readFileSync(stateJsonPath, "utf8"));
    const rawCalls = readFileSync(callsLogPath, "utf8")
      .split("\n")
      .map((line) => line.trim())
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    return { ...st, calls: rawCalls };
  }

  function readCalls() {
    const raw = readFileSync(callsLogPath, "utf8").trim();
    if (!raw) return [];
    return raw
      .split("\n")
      .map((line) => {
        try {
          return JSON.parse(line);
        } catch {
          return null;
        }
      })
      .filter(Boolean);
  }

  function clearCalls() {
    writeFileSync(callsLogPath, "");
  }

  function runHook(sub, payload, extraEnv = {}) {
    const res = spawnSync(process.execPath, [HOOK_SCRIPT, sub], {
      cwd: REPO_ROOT,
      input: JSON.stringify(payload),
      encoding: "utf8",
      env: { ...baseEnv, ...extraEnv },
      timeout: 15_000,
    });
    assert.equal(res.status, 0, `hook ${sub} exited ${res.status}: ${res.stderr}`);
    return JSON.parse(res.stdout.trim());
  }

  function runStatus(args = [], extraEnv = {}) {
    const res = spawnSync(process.execPath, [STATUS_SCRIPT, ...args], {
      cwd: REPO_ROOT,
      encoding: "utf8",
      env: { ...baseEnv, ...extraEnv },
      timeout: 15_000,
    });
    assert.equal(res.status, 0, `status exited ${res.status}: ${res.stderr}`);
    return res.stdout;
  }

  return {
    root,
    ws,
    cfg,
    state,
    baseEnv,
    updateFakeState,
    readFakeState,
    readCalls,
    clearCalls,
    runHook,
    runStatus,
  };
}

afterEach(() => {
  while (tempDirs.length) rmSync(tempDirs.pop(), { recursive: true, force: true });
});

describe("hooks integration (real hook.mjs process)", () => {
  it("stays completely silent in an unwired workspace with zero CLI calls (R2)", () => {
    const fx = makeFixture({ agent: "" });
    const out1 = fx.runHook(
      "session-start",
      { conversationId: "conv-1", workspacePaths: [fx.ws] },
      { AGENTBUS_AGENT: "ambient-leaked-agent" },
    );
    assert.deepEqual(out1, {});
    const out2 = fx.runHook("pre-tool-use", {
      conversationId: "conv-1",
      workspacePaths: [fx.ws],
      toolCall: { id: "t1", name: "run_command", args: { CommandLine: "echo hi" } },
    });
    assert.deepEqual(out2, {});
    const out3 = fx.runHook("stop", {
      conversationId: "conv-1",
      workspacePaths: [fx.ws],
      terminationReason: "NO_TOOL_CALL",
      fullyIdle: true,
      continuationActive: false,
    });
    assert.deepEqual(out3, { decision: "stop" });
    assert.equal(fx.readCalls().length, 0);
  });

  it("SessionStart seeds cursor before catch-up, registers session, and emits systemMessage (R5)", () => {
    const fx = makeFixture({
      fakeState: {
        inboxRows: [
          { delivery_id: "01HIST001", subject: "Old mail", sender_display: "alice", agent_seq: 42 },
        ],
        sessionStartText: "AgentBus: 1 unread message waiting from alice.",
      },
    });
    const out = fx.runHook("session-start", {
      conversationId: "conv-top-1",
      rootConversationId: "conv-top-1",
      workspacePaths: [fx.ws],
    });
    assert.equal(out.injectSteps?.length, 1);
    assert.match(out.injectSteps[0].systemMessage.systemMessage, /1 unread message waiting/);

    // Verify seeding ran BEFORE session-start catch-up and cursor is 42.
    const calls = fx.readCalls();
    const inboxIdx = calls.findIndex((c) => c.bin === "agentbus" && c.args[0] === "inbox");
    const startIdx = calls.findIndex((c) => c.bin === "agentbus-hook" && c.sub === "session-start");
    assert.ok(inboxIdx !== -1 && startIdx !== -1 && inboxIdx < startIdx);

    // Verify sessions.json registered the conversation.
    const sessions = JSON.parse(readFileSync(join(fx.state, "sessions.json"), "utf8"));
    assert.equal(sessions["builder-1"].conversationId, "conv-top-1");

    // Subagent SessionStart is ignored.
    const subOut = fx.runHook("session-start", {
      conversationId: "conv-sub-1",
      rootConversationId: "conv-top-1",
      workspacePaths: [fx.ws],
    });
    assert.deepEqual(subOut, {});
  });

  it("SessionStart refuses full/admin operator key with a one-time warning (R4)", () => {
    const fx = makeFixture({
      fakeState: {
        whoamiBody: { key: { bound_agents: ["builder-1"], scope: "full" } },
      },
    });
    const first = fx.runHook("session-start", {
      conversationId: "conv-op-1",
      workspacePaths: [fx.ws],
    });
    assert.match(first.injectSteps[0].systemMessage.systemMessage, /full scope, not a session key/);

    // Warning fires at most once per conversation.
    const second = fx.runHook("session-start", {
      conversationId: "conv-op-1",
      workspacePaths: [fx.ws],
    });
    assert.deepEqual(second, {});
  });

  it("PreToolUse blocks verified deny, degrades on crash/UNVETTED, and surfaces notice on PreInvocation (R6, R7)", () => {
    const fx = makeFixture({
      fakeState: {
        guardDecision: "deny",
        guardReason: "production deploy requires Futex sign-off",
      },
    });
    const denied = fx.runHook("pre-tool-use", {
      conversationId: "conv-g1",
      rootConversationId: "conv-g1",
      workspacePaths: [fx.ws],
      toolCall: { id: "t1", name: "run_command", args: { CommandLine: "deploy prod" } },
    });
    assert.deepEqual(denied, {
      decision: "deny",
      reason: "AgentBus blocked this action: production deploy requires Futex sign-off",
    });

    // Verify Antigravity toolCall was translated to AgentBus {tool_name, tool_input}.
    const guardCall = fx.readCalls().find((c) => c.sub === "pre-tool-use");
    assert.deepEqual(JSON.parse(guardCall.stdin), {
      tool_name: "run_command",
      tool_input: { CommandLine: "deploy prod" },
    });

    // Guard crash degrades to allow ({}) and queues one-time notice for PreInvocation.
    fx.updateFakeState({ guardCrash: true, pendingText: "AgentBus: 1 pending item" });
    const degraded = fx.runHook("pre-tool-use", {
      conversationId: "conv-g1",
      rootConversationId: "conv-g1",
      workspacePaths: [fx.ws],
      toolCall: { id: "t2", name: "read_file", args: { Path: "/tmp/a" } },
    });
    assert.deepEqual(degraded, {});

    // PreInvocation with invocationNum > 0 is debounced to {}.
    const midTurn = fx.runHook("pre-invocation", {
      conversationId: "conv-g1",
      rootConversationId: "conv-g1",
      workspacePaths: [fx.ws],
      invocationNum: 2,
    });
    assert.deepEqual(midTurn, {});

    // PreInvocation with invocationNum === 0 injects pending + drained UNVETTED warning once.
    const turnStart = fx.runHook("pre-invocation", {
      conversationId: "conv-g1",
      rootConversationId: "conv-g1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    const msg = turnStart.injectSteps[0].systemMessage.systemMessage;
    assert.match(msg, /1 pending item/);
    assert.match(msg, /UNVETTED/);

    // Next turn does not repeat the already-shown guard warning.
    fx.updateFakeState({ pendingText: "" });
    const nextTurn = fx.runHook("pre-invocation", {
      conversationId: "conv-g1",
      rootConversationId: "conv-g1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.deepEqual(nextTurn, {});
  });

  it("Stop wakes on fresh mail and respects continuationActive, terminationReason, sidecar lock, passive watch-check, and wake=off (R8)", () => {
    const fx = makeFixture({
      fakeState: {
        inboxRows: [
          { delivery_id: "01LIVE0001", subject: "Please check build", sender_display: "ci-bot", agent_seq: 10 },
        ],
      },
    });

    // Guard clauses that must return decision: "stop" immediately:
    assert.deepEqual(
      fx.runHook("stop", {
        conversationId: "conv-s1",
        workspacePaths: [fx.ws],
        terminationReason: "USER_CANCELED",
        fullyIdle: true,
        continuationActive: false,
      }),
      { decision: "stop" },
    );
    assert.deepEqual(
      fx.runHook("stop", {
        conversationId: "conv-s1",
        workspacePaths: [fx.ws],
        terminationReason: "NO_TOOL_CALL",
        fullyIdle: true,
        continuationActive: true,
        executionNum: 5,
      }),
      { decision: "stop" },
    );
    assert.deepEqual(
      fx.runHook("stop", {
        conversationId: "conv-s1",
        workspacePaths: [fx.ws],
        terminationReason: "NO_TOOL_CALL",
        fullyIdle: false,
        continuationActive: false,
      }),
      { decision: "stop" },
    );
    assert.deepEqual(
      fx.runHook(
        "stop",
        {
          conversationId: "conv-s1",
          workspacePaths: [fx.ws],
          terminationReason: "NO_TOOL_CALL",
          fullyIdle: true,
          continuationActive: false,
        },
        { AGENTBUS_WAKE: "off" },
      ),
      { decision: "stop" },
    );

    // Passive when another harness holds the agent (watch-check exit 4):
    fx.updateFakeState({
      watchCheckCode: 4,
      watchCheckBody: { holders: [{ kind: "omo", path: "/tmp/omo.lock" }] },
    });
    assert.deepEqual(
      fx.runHook("stop", {
        conversationId: "conv-s1",
        workspacePaths: [fx.ws],
        terminationReason: "NO_TOOL_CALL",
        fullyIdle: true,
        continuationActive: false,
      }),
      { decision: "stop" },
    );

    // Yields when unified watcher lock is held by a live PID (this process)
    // WITHOUT making any CLI/network calls (lock-first fast path)!
    fx.updateFakeState({ watchCheckCode: 0, watchCheckBody: { holders: [] } });
    fx.clearCalls();
    const lockFile = join(fx.state, "watch-builder-1.lock");
    writeFileSync(lockFile, `${process.pid}\n`);
    assert.deepEqual(
      fx.runHook("stop", {
        conversationId: "conv-s1",
        workspacePaths: [fx.ws],
        terminationReason: "NO_TOOL_CALL",
        fullyIdle: true,
        continuationActive: false,
      }),
      { decision: "stop" },
    );
    assert.equal(fx.readCalls().length, 0);
    rmSync(lockFile);

    // Normal clean turn end claims the fresh delivery and returns decision: "continue"!
    const wake = fx.runHook("stop", {
      conversationId: "conv-s1",
      rootConversationId: "conv-s1",
      workspacePaths: [fx.ws],
      terminationReason: "NO_TOOL_CALL",
      fullyIdle: true,
      continuationActive: false,
      executionNum: 0,
    });
    assert.equal(wake.decision, "continue");
    assert.match(wake.reason, /01LIVE0001/);
    assert.match(wake.reason, /Please check build/);

    // Log line was flushed synchronously before exit (Bug #3 regression).
    const logText = readFileSync(join(fx.cfg, "agy-plugin.log"), "utf8");
    assert.match(logText, /wake handed over 1 message\(s\), cursor 10/);

    // Follow-up message arriving during continuationActive=true (executionNum=1)
    // STILL wakes because cursor advances monotonically (Bug #1 & #2 regression)!
    fx.updateFakeState({
      inboxRows: [
        { delivery_id: "01LIVE0001", subject: "Please check build", sender_display: "ci-bot", agent_seq: 10 },
        { delivery_id: "01LIVE0002", subject: "Follow-up reply", sender_display: "bob", agent_seq: 11 },
      ],
    });
    const wake2 = fx.runHook("stop", {
      conversationId: "conv-s1",
      rootConversationId: "conv-s1",
      workspacePaths: [fx.ws],
      terminationReason: "NO_TOOL_CALL",
      fullyIdle: true,
      continuationActive: true,
      executionNum: 1,
    });
    assert.equal(wake2.decision, "continue");
    assert.match(wake2.reason, /01LIVE0002/);
    assert.doesNotMatch(wake2.reason, /01LIVE0001/);

    // Same inbox with no newer seq stops cleanly (no infinite loop).
    const done = fx.runHook("stop", {
      conversationId: "conv-s1",
      rootConversationId: "conv-s1",
      workspacePaths: [fx.ws],
      terminationReason: "NO_TOOL_CALL",
      fullyIdle: true,
      continuationActive: true,
      executionNum: 2,
    });
    assert.deepEqual(done, { decision: "stop" });
  });

  it("suppresses Turn-1 PreInvocation duplicate after SessionStart and deduplicates unchanged pending across turns (Bug #4)", () => {
    const fx = makeFixture({
      fakeState: {
        sessionStartText: "AgentBus: 2 unread message(s) for builder-1.",
        pendingText: "AgentBus: 2 unread message(s) waiting.",
      },
    });
    const start = fx.runHook("session-start", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
    });
    assert.match(start.injectSteps[0].systemMessage.systemMessage, /2 unread message/);
    assert.match(start.injectSteps[0].systemMessage.systemMessage, /watch-once\.mjs/);

    // Immediate Turn-1 PreInvocation must NOT re-inject the same unread list.
    const pre1 = fx.runHook("pre-invocation", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.deepEqual(pre1, {});

    // Turn 2 with new pending injects once.
    const pre2 = fx.runHook("pre-invocation", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.match(pre2.injectSteps[0].systemMessage.systemMessage, /2 unread message\(s\) waiting/);

    // Turn 3 with IDENTICAL pending text does NOT spam trajectory again.
    const pre3 = fx.runHook("pre-invocation", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.deepEqual(pre3, {});

    // Turn 4 with CHANGED pending text DOES inject.
    fx.updateFakeState({ pendingText: "AgentBus: 3 unread message(s) waiting." });
    const pre4 = fx.runHook("pre-invocation", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.match(pre4.injectSteps[0].systemMessage.systemMessage, /3 unread message\(s\) waiting/);

    // Self-healing monitor: if a prior watch-once existed and its lock is gone,
    // PreInvocation reminds the session to re-arm; when lock IS held, silent.
    writeFileSync(
      join(fx.state, "watcher-meta-builder-1.json"),
      JSON.stringify({ pid: 999999, kind: "watch-once", state: "stopped", agent: "builder-1" }),
    );
    fx.updateFakeState({ pendingText: "" });
    const heal = fx.runHook("pre-invocation", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.match(heal.injectSteps[0].systemMessage.systemMessage, /no longer running/);
    assert.match(heal.injectSteps[0].systemMessage.systemMessage, /watch-once\.mjs/);

    writeFileSync(join(fx.state, "watch-builder-1.lock"), `${process.pid}\n`);
    const healthy = fx.runHook("pre-invocation", {
      conversationId: "conv-dedupe-1",
      rootConversationId: "conv-dedupe-1",
      workspacePaths: [fx.ws],
      invocationNum: 0,
    });
    assert.deepEqual(healthy, {});
    rmSync(join(fx.state, "watch-builder-1.lock"));
  });

  it("status.mjs prints structured JSON and human summary (R11)", () => {
    const fx = makeFixture();
    const jsonRaw = fx.runStatus(["--workspace", fx.ws, "--json"]);
    const parsed = JSON.parse(jsonRaw);
    assert.equal(parsed.agent, "builder-1");
    assert.equal(parsed.credentialPresent, true);
    assert.equal(parsed.keyBinding.ok, true);
    assert.match(parsed.wakeMode, /turn-boundary/);

    const text = fx.runStatus(["--workspace", fx.ws]);
    assert.match(text, /AgentBus \(agy plugin/);
    assert.match(text, /builder-1/);
  });

  it("shares stateDir across hooks (with PLUGIN_DATA set) and status.mjs (without PLUGIN_DATA)", () => {
    const fx = makeFixture();
    const xdgState = join(fx.root, "xdg-state");
    const hookEnv = {
      AGENTBUS_AGY_STATE_DIR: "",
      XDG_STATE_HOME: xdgState,
      PLUGIN_DATA: join(fx.root, "different-plugin-data-dir"),
    };
    fx.runHook(
      "session-start",
      { conversationId: "conv-shared-1", rootConversationId: "conv-shared-1", workspacePaths: [fx.ws] },
      hookEnv,
    );
    const statusJson = JSON.parse(
      fx.runStatus(["--workspace", fx.ws, "--json"], {
        AGENTBUS_AGY_STATE_DIR: "",
        XDG_STATE_HOME: xdgState,
        PLUGIN_DATA: "",
      }),
    );
    assert.equal(statusJson.registeredSession?.conversationId, "conv-shared-1");
  });

  it("Stop honors AGENTBUS_AGY_STOP_WINDOW grace polling until mail arrives", () => {
    const fx = makeFixture({ fakeState: { inboxRows: [] } });
    // Delay-write an unread row from a timer? Instead use a fake CLI that returns
    // a row on its 2nd inbox call.
    const counterFile = join(fx.root, "poll-count.txt");
    writeFileSync(counterFile, "0");
    const pollCli = join(fx.root, "bin", "agentbus-poll");
    writeFileSync(
      pollCli,
      `#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "whoami") {
  process.stdout.write(JSON.stringify({ key: { bound_agents: ["builder-1"], scope: "send" } }));
  process.exit(0);
}
if (args[0] === "watch-check") {
  process.stdout.write(JSON.stringify({ holders: [] }));
  process.exit(0);
}
if (args[0] === "inbox") {
  const n = Number(readFileSync(${JSON.stringify(counterFile)}, "utf8")) + 1;
  writeFileSync(${JSON.stringify(counterFile)}, String(n));
  if (n >= 2) {
    process.stdout.write(JSON.stringify([{ delivery_id: "01POLL0002", subject: "Arrived during window", sender_display: "peer", agent_seq: 99 }]));
  } else {
    process.stdout.write("[]");
  }
  process.exit(0);
}
process.exit(0);
`,
    );
    chmodSync(pollCli, 0o755);

    const out = fx.runHook(
      "stop",
      {
        conversationId: "conv-win",
        rootConversationId: "conv-win",
        workspacePaths: [fx.ws],
        terminationReason: "NO_TOOL_CALL",
        fullyIdle: true,
        continuationActive: false,
      },
      {
        AGENTBUS_BIN: pollCli,
        AGENTBUS_AGY_STOP_WINDOW: "3",
        AGENTBUS_REWAKE_INTERVAL: "1",
      },
    );
    assert.equal(out.decision, "continue");
    assert.match(out.reason, /01POLL0002/);
  });

  it("resolves wired workspacePaths[1] behind unwired workspacePaths[0] and auto-arms resumed sessions once in PreInvocation (SPEC 0004)", () => {
    const fx = makeFixture();
    const unwiredParent = join(fx.root, "unwired-parent");
    mkdirSync(unwiredParent, { recursive: true });

    // Resumed session (no SessionStart, no prior watcher-meta): PreInvocation
    // finds builder-1 in workspacePaths[1] and injects watch-once.mjs once.
    const resumed1 = fx.runHook("pre-invocation", {
      conversationId: "conv-resumed-1",
      rootConversationId: "conv-resumed-1",
      workspacePaths: [unwiredParent, fx.ws],
      cwd: unwiredParent,
      invocationNum: 0,
    });
    const text1 = resumed1.injectSteps?.[0]?.systemMessage?.systemMessage || "";
    assert.match(text1, /watch-once\.mjs/);
    assert.match(text1, new RegExp(fx.ws.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")));

    // Subsequent turn does not spam the prompt when never armed.
    const resumed2 = fx.runHook("pre-invocation", {
      conversationId: "conv-resumed-1",
      rootConversationId: "conv-resumed-1",
      workspacePaths: [unwiredParent, fx.ws],
      cwd: unwiredParent,
      invocationNum: 0,
    });
    assert.deepEqual(resumed2, {});

    // When an external watcher holds the stream on Turn 1, PreInvocation stays
    // passive without burning the one-shot flag, then arms once external yields.
    fx.updateFakeState({
      watchCheckCode: 4,
      watchCheckBody: { holders: [{ kind: "session_monitor", path: "/tmp/claude.pid" }] },
    });
    const passiveTurn = fx.runHook("pre-invocation", {
      conversationId: "conv-resumed-2",
      rootConversationId: "conv-resumed-2",
      workspacePaths: [unwiredParent, fx.ws],
      invocationNum: 0,
    });
    assert.deepEqual(passiveTurn, {});

    fx.updateFakeState({ watchCheckCode: 0, watchCheckBody: { holders: [] } });
    const afterExternalYields = fx.runHook("pre-invocation", {
      conversationId: "conv-resumed-2",
      rootConversationId: "conv-resumed-2",
      workspacePaths: [unwiredParent, fx.ws],
      invocationNum: 0,
    });
    assert.match(
      afterExternalYields.injectSteps?.[0]?.systemMessage?.systemMessage || "",
      /watch-once\.mjs/,
    );
  });
});
