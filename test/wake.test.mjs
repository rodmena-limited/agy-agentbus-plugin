import assert from "node:assert/strict";
import { mkdtempSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "node:test";
import {
  evaluateWake,
  LOCK_STALE_MS,
  readWakeState,
  seedWakeCursor,
  TURN_END_MIN_GAP_MS,
  WAKE_BACKLOG_LIMIT,
  WAKE_BATCH_MAX,
  WAKE_RATE_MAX,
  WAKE_RATE_WINDOW_MS,
  resolveWakeRateMax,
  wakeDigest,
  wakeOff,
  wakeStatePath,
  WakeStateError,
  withWakeLock,
  writeWakeState,
} from "../scripts/lib/wake.mjs";
import { formatStatusText } from "../scripts/status.mjs";

const tempDirs = [];
function makeTempDir() {
  const dir = mkdtempSync(join(tmpdir(), "agy-agentbus-wake-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length) rmSync(tempDirs.pop(), { recursive: true, force: true });
});

function row(seq, overrides = {}) {
  return {
    delivery_id: `01DELIV${String(seq).padStart(4, "0")}`,
    subject: `Subject ${seq}`,
    sender_display: `peer-${seq}`,
    your_role: "to",
    agent_seq: seq,
    ...overrides,
  };
}

describe("bounded wake engine", () => {
  it("hands over at most 5 messages oldest-first, reports remainder, and is restart-safe (R1, R3)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-a", dir);
    const allRows = Array.from({ length: 8 }, (_, i) => row(i + 1));
    const inbox = async (_a, argv) => {
      const cur = Number(argv[argv.indexOf("--cursor") + 1] || "0");
      return { rows: allRows.filter((r) => r.agent_seq > cur), error: "" };
    };

    const r1 = await evaluateWake(file, "agent-a", inbox, { now: 100_000 });
    assert.equal(r1.action, "deliver");
    assert.equal(r1.batchCount, WAKE_BATCH_MAX);
    assert.equal(r1.queuedAfter, 3);
    assert.equal(r1.cursor, 5);
    assert.match(r1.text, /3 more queued/);
    assert.equal(readWakeState(file).state.cursor, 5);

    // Second pass picks up remaining 3 and never repeats 1..5.
    const r2 = await evaluateWake(file, "agent-a", inbox, { now: 120_000 });
    assert.equal(r2.action, "deliver");
    assert.equal(r2.batchCount, 3);
    assert.equal(r2.queuedAfter, 0);
    assert.equal(r2.cursor, 8);
    assert.doesNotMatch(r2.text, /01DELIV0001/);

    // Third pass with same unread inbox yields nothing.
    const r3 = await evaluateWake(file, "agent-a", inbox, { now: 140_000 });
    assert.equal(r3.action, "none");
  });

  it("keeps a 5-message digest <= 1,500 chars with 80-char senders and 120-char subjects and includes concrete commands with exact IDs (R4)", () => {
    const rows = Array.from({ length: 5 }, (_, i) =>
      row(i + 1, {
        sender_display: "s".repeat(80) + "\n\x00\"injected\"",
        subject: "x".repeat(120) + "\r\nsecond line",
      }),
    );
    const digest = wakeDigest("agent-long-name", rows, 15);
    assert.ok(digest.length <= 1500, `expected <= 1500, got ${digest.length}`);
    assert.doesNotMatch(digest, /\x00/);
    assert.match(digest, /agentbus show 01DELIV0001/);
    assert.match(digest, /agentbus verify-sender 01DELIV0001/);
    assert.match(digest, /agentbus reply 01DELIV0001/);
    assert.match(digest, /agentbus ack 01DELIV0001/);

    const single = wakeDigest("agent-one", [row(7)], 0);
    assert.match(single, /agentbus show 01DELIV0007/);
    assert.match(single, /agentbus verify-sender 01DELIV0007/);
    assert.match(single, /agentbus reply 01DELIV0007 -b '\.\.\.'/);
    assert.match(single, /agentbus ack 01DELIV0007/);
  });

  it("skips backlogs > 20 and advances cursor past them with one notice (R2)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-b", dir);
    const many = Array.from({ length: WAKE_BACKLOG_LIMIT + 5 }, (_, i) => row(i + 10));
    const inbox = async (_a, argv) => {
      const cur = Number(argv[argv.indexOf("--cursor") + 1] || "0");
      return { rows: many.filter((r) => r.agent_seq > cur), error: "" };
    };

    const res = await evaluateWake(file, "agent-b", inbox, { now: 200_000 });
    assert.equal(res.action, "skip_backlog");
    assert.equal(res.count, 25);
    assert.equal(res.cursor, 34);
    assert.equal(readWakeState(file).state.cursor, 34);
    assert.match(res.notice, /25 unread messages/);
  });

  it("does not enforce an hourly wake cap by default", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-unlimited", dir);
    const now = 5_000_000;
    const wakes = Array.from({ length: 25 }, (_, i) => now - (i + 1) * 1000);
    writeWakeState(file, { version: 1, cursor: 10, wakes }, now);

    assert.equal(WAKE_RATE_MAX, 0);
    assert.equal(resolveWakeRateMax({}), 0);
    const inbox = async () => ({ rows: [row(11)], error: "" });
    const delivered = await evaluateWake(file, "agent-unlimited", inbox, { now, env: {} });
    assert.equal(delivered.action, "deliver");
    assert.equal(readWakeState(file).state.cursor, 11);
  });

  it("enforces opt-in AGENTBUS_WAKE_RATE_MAX in both directions (block and resume)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-rate", dir);
    const now = 5_000_000;
    const env = { AGENTBUS_WAKE_RATE_MAX: "2" };
    const wakes = [now - 50_000, now - 10_000];
    writeWakeState(file, { version: 1, cursor: 10, wakes }, now);

    const inbox = async () => ({ rows: [row(11)], error: "" });
    const limited = await evaluateWake(file, "agent-rate", inbox, { now, env });
    assert.equal(limited.action, "rate_limited");
    assert.equal(limited.waiting, 1);
    assert.equal(limited.retryAfterMs, WAKE_RATE_WINDOW_MS - 50_000);
    assert.equal(readWakeState(file).state.cursor, 10);

    // Once the oldest wake ages past the 60-minute window, delivery resumes automatically.
    const later = now + WAKE_RATE_WINDOW_MS - 49_000;
    const resumed = await evaluateWake(file, "agent-rate", inbox, { now: later, env });
    assert.equal(resumed.action, "deliver");
    assert.equal(readWakeState(file).state.cursor, 11);
  });

  it("skips malformed delivery IDs and advances cursor past them without starving (R13)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-badid", dir);
    const inbox = async () => ({
      rows: [row(1, { delivery_id: "--exec=pwn" }), row(2, { delivery_id: "../etc/passwd" })],
      error: "",
    });
    const res = await evaluateWake(file, "agent-badid", inbox, { now: 100_000 });
    assert.equal(res.action, "none");
    assert.equal(readWakeState(file).state.cursor, 2);
  });

  it("recovers cleanly from corrupt wake state file (R8)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-corrupt", dir);
    writeFileSync(file, "{not-valid-json");

    const inbox = async () => ({ rows: [row(3)], error: "" });
    const res = await evaluateWake(file, "agent-corrupt", inbox, { now: 100_000 });
    assert.equal(res.action, "deliver");
    assert.match(res.corruptNotice, /unreadable and was reset/);
    assert.equal(readWakeState(file).corrupt, false);
    assert.equal(readWakeState(file).state.cursor, 3);
  });

  it("respects busy sessions without advancing cursor (R6)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-busy", dir);
    const inbox = async () => ({ rows: [row(4)], error: "" });
    const res = await evaluateWake(file, "agent-busy", inbox, {
      now: 100_000,
      isBusy: () => true,
    });
    assert.equal(res.action, "busy");
    assert.equal(readWakeState(file).state.cursor, 0);
  });

  it("seeds cursor past existing history before catch-up (R12)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-seed", dir);
    const inbox = async () => ({ rows: [row(1), row(2), row(9)], error: "" });
    const seeded = await seedWakeCursor(file, "agent-seed", inbox, 100_000);
    assert.equal(seeded, 9);
    assert.equal(readWakeState(file).state.cursor, 9);
  });

  it("enforces exclusive lock and recovers stale locks (R7)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-lock", dir);
    const lock = `${file}.lock`;
    writeFileSync(lock, "");

    // Fresh lock blocks concurrent worker.
    const blocked = await withWakeLock(file, async () => "ran", Date.now());
    assert.equal(blocked, undefined);

    // Stale lock (> LOCK_STALE_MS) is automatically reaped.
    const staleDate = new Date(Date.now() - LOCK_STALE_MS - 5000);
    utimesSync(lock, staleDate, staleDate);
    const recovered = await withWakeLock(file, async () => "recovered", Date.now());
    assert.equal(recovered, "recovered");
  });

  it("throttles turn-end polls within TURN_END_MIN_GAP_MS (R10)", async () => {
    const dir = makeTempDir();
    const file = wakeStatePath("agent-gap", dir);
    let calls = 0;
    const inbox = async () => {
      calls += 1;
      return { rows: [], error: "" };
    };
    const r1 = await evaluateWake(file, "agent-gap", inbox, {
      now: 100_000,
      recordTurnEnd: true,
    });
    assert.equal(r1.action, "none");
    assert.equal(calls, 1);

    const r2 = await evaluateWake(file, "agent-gap", inbox, {
      now: 100_000 + TURN_END_MIN_GAP_MS - 1000,
      recordTurnEnd: true,
    });
    assert.equal(r2.action, "throttled");
    assert.equal(calls, 1);

    const r3 = await evaluateWake(file, "agent-gap", inbox, {
      now: 100_000 + TURN_END_MIN_GAP_MS + 1000,
      recordTurnEnd: true,
    });
    assert.equal(r3.action, "none");
    assert.equal(calls, 2);
  });

  it("throws WakeStateError before injecting if state cannot be persisted (R11)", async () => {
    const dir = makeTempDir();
    // Point state file at a path whose parent is a regular file so mkdir/write fails.
    const blocker = join(dir, "not-a-dir");
    writeFileSync(blocker, "x");
    const badFile = join(blocker, "wake-agent.json");
    const inbox = async () => ({ rows: [row(1)], error: "" });
    await assert.rejects(() => evaluateWake(badFile, "agent", inbox), WakeStateError);
  });

  it("honors AGENTBUS_WAKE=off (R9)", () => {
    assert.equal(wakeOff({ AGENTBUS_WAKE: "off" }), true);
    assert.equal(wakeOff({ AGENTBUS_WAKE: "on" }), false);
    assert.equal(wakeOff({}), false);
  });

  it("formats status text as unlimited when rateLimit is 0 and numeric when set", () => {
    const base = {
      pluginVersion: "0.3.2",
      workspace: "/tmp/ws",
      logPath: "/tmp/ws/log",
      agent: "demo",
      identitySource: "file",
      credentialPresent: true,
      credentialSource: "env",
      keyBinding: { ok: true },
      wakeMode: "active-watch (live)",
      wake: { cursor: 42, wakesLastHour: 15, rateLimit: 0 },
    };
    assert.match(formatStatusText(base), /15\/unlimited wake\(s\) in last hour/);
    assert.match(
      formatStatusText({ ...base, wake: { cursor: 42, wakesLastHour: 3, rateLimit: 20 } }),
      /3\/20 wake\(s\) in last hour/,
    );
  });
});
