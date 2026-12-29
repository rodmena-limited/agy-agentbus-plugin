import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "node:test";
import {
  extractWorkspace,
  extractWorkspaces,
  isSubagentPayload,
  isValidAgentName,
  keyBindingVerdict,
  parseEnvApiKey,
  resolveIdentity,
  resolveKey,
  resolveWorktreeBleed,
  verifyKeyBinding,
} from "../scripts/lib/identity.mjs";

const tempDirs = [];
function makeTempDir() {
  const dir = mkdtempSync(join(tmpdir(), "agy-agentbus-id-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length) rmSync(tempDirs.pop(), { recursive: true, force: true });
});

describe("identity & credentials", () => {
  it("validates agent names and rejects path traversal (REG-8d)", () => {
    assert.equal(isValidAgentName("builder-1"), true);
    assert.equal(isValidAgentName("team.alpha_2"), true);
    assert.equal(isValidAgentName("../operator"), false);
    assert.equal(isValidAgentName("a/b"), false);
    assert.equal(isValidAgentName("foo..bar"), false);
    assert.equal(isValidAgentName("-leading-dash"), false);
    assert.equal(isValidAgentName("has space"), false);
    assert.equal(isValidAgentName(""), false);
  });

  it("prefers workspace .agentbus/agent over ambient shell AGENTBUS_AGENT", () => {
    const ws = makeTempDir();
    mkdirSync(join(ws, ".agentbus"), { recursive: true });
    writeFileSync(join(ws, ".agentbus", "agent"), "workspace-agent\n");
    const sub = join(ws, "packages", "app");
    mkdirSync(sub, { recursive: true });

    const id = resolveIdentity(
      { workspacePaths: [sub] },
      { AGENTBUS_AGENT: "leaked-shell-agent" },
    );
    assert.equal(id.agent, "workspace-agent");
    assert.equal(id.source, "workspace-file");
  });

  it("stays completely silent in unwired workspaces even when AGENTBUS_AGENT is exported", () => {
    const ws = makeTempDir();
    const id = resolveIdentity(
      { workspacePaths: [ws] },
      { AGENTBUS_AGENT: "leaked-shell-agent" },
    );
    assert.equal(id.agent, "");
    assert.equal(id.source, "none");
  });

  it("rejects hostile .agentbus/agent traversal and never falls through to parent or env", () => {
    const parent = makeTempDir();
    mkdirSync(join(parent, ".agentbus"), { recursive: true });
    writeFileSync(join(parent, ".agentbus", "agent"), "good-parent\n");

    const child = join(parent, "untrusted-repo");
    mkdirSync(join(child, ".agentbus"), { recursive: true });
    writeFileSync(join(child, ".agentbus", "agent"), "../operator\n");

    const id = resolveIdentity(
      { workspacePaths: [child] },
      { AGENTBUS_AGENT: "env-agent", AGENTBUS_AGY_ALLOW_ENV_AGENT: "1" },
    );
    assert.equal(id.agent, "");
    assert.equal(id.source, "invalid-name");
    assert.equal(id.rejected, "../operator");

    const key = resolveKey("../operator", { AGENTBUS_CONFIG_DIR: parent });
    assert.equal(key.key, "");
    assert.equal(key.source, "invalid-agent");
  });

  it("enforces AGENTBUS_AGY_OPT_IN_ONLY=1 via agy-workspaces.txt", () => {
    const cfg = makeTempDir();
    const wsA = makeTempDir();
    const wsB = makeTempDir();
    mkdirSync(join(wsA, ".agentbus"), { recursive: true });
    writeFileSync(join(wsA, ".agentbus", "agent"), "agent-a\n");
    mkdirSync(join(wsB, ".agentbus"), { recursive: true });
    writeFileSync(join(wsB, ".agentbus", "agent"), "agent-b\n");
    writeFileSync(join(cfg, "agy-workspaces.txt"), `${wsA}\n`);

    const env = { AGENTBUS_CONFIG_DIR: cfg, AGENTBUS_AGY_OPT_IN_ONLY: "1" };
    assert.equal(resolveIdentity({ workspacePaths: [wsA] }, env).agent, "agent-a");
    assert.equal(resolveIdentity({ workspacePaths: [wsB] }, env).agent, "");
    assert.equal(resolveIdentity({ workspacePaths: [wsB] }, env).source, "not-opted-in");
  });

  it("corrects linked git worktree identity bleed (#129)", () => {
    const root = makeTempDir();
    const main = join(root, "main-repo");
    const wt = join(root, "linked-wt");
    const mainGit = join(main, ".git");
    const wtGitDir = join(mainGit, "worktrees", "linked-wt");

    mkdirSync(join(main, ".agentbus"), { recursive: true });
    mkdirSync(wtGitDir, { recursive: true });
    mkdirSync(join(wt, ".agentbus"), { recursive: true });

    writeFileSync(join(main, ".agentbus", "agent"), "main-agent\n");
    writeFileSync(join(wt, ".agentbus", "agent"), "wt-agent\n");
    writeFileSync(join(wt, ".git"), `gitdir: ${wtGitDir}\n`);
    writeFileSync(join(wtGitDir, "commondir"), "../..\n");

    assert.equal(resolveWorktreeBleed(wt, "main-agent"), "wt-agent");
    // Explicit unrelated override is preserved.
    assert.equal(resolveWorktreeBleed(wt, "operator-override"), null);
  });

  it("extracts workspace from workspacePaths or cwd and detects subagents", () => {
    const ws = makeTempDir();
    assert.equal(extractWorkspace({ workspacePaths: [ws] }), ws);
    assert.equal(extractWorkspace({ workspacePaths: [], cwd: ws }), ws);
    assert.equal(extractWorkspace({ workspacePaths: ["relative/path"] }), "");

    assert.equal(
      isSubagentPayload({ conversationId: "sub-1", rootConversationId: "root-1" }),
      true,
    );
    assert.equal(
      isSubagentPayload({ conversationId: "root-1", rootConversationId: "root-1" }),
      false,
    );
    assert.equal(isSubagentPayload({ conversationId: "only-1" }), false);
  });

  it("scans all workspacePaths and prefers wired cwd in multi-workspace sessions (SPEC 0004 R1)", () => {
    const unwiredParent = makeTempDir();
    const wiredChild = join(unwiredParent, "stabilize-audit");
    const otherWired = makeTempDir();
    mkdirSync(join(wiredChild, ".agentbus"), { recursive: true });
    writeFileSync(join(wiredChild, ".agentbus", "agent"), "stabilize-auditor-1\n");
    mkdirSync(join(otherWired, ".agentbus"), { recursive: true });
    writeFileSync(join(otherWired, ".agentbus", "agent"), "other-repo-agent\n");

    // Unwired workspacePaths[0] must NOT shadow wired workspacePaths[1].
    const id1 = resolveIdentity(
      { workspacePaths: [unwiredParent, wiredChild], cwd: unwiredParent },
      {},
    );
    assert.equal(id1.agent, "stabilize-auditor-1");
    assert.equal(id1.workspace, wiredChild);
    assert.equal(id1.source, "workspace-file");

    // Active wired cwd beats an older wired workspace at workspacePaths[0].
    const id2 = resolveIdentity(
      { workspacePaths: [otherWired, wiredChild], cwd: wiredChild },
      {},
    );
    assert.equal(id2.agent, "stabilize-auditor-1");
    assert.equal(id2.workspace, wiredChild);

    // Deduplicates duplicate paths while keeping order.
    assert.deepEqual(
      extractWorkspaces({ workspacePaths: [unwiredParent, wiredChild], cwd: wiredChild }),
      [wiredChild, unwiredParent],
    );

    // Hostile .agentbus/agent in an earlier workspace still fails closed (REG-8d).
    const hostile = makeTempDir();
    mkdirSync(join(hostile, ".agentbus"), { recursive: true });
    writeFileSync(join(hostile, ".agentbus", "agent"), "../operator\n");
    const idHostile = resolveIdentity({ workspacePaths: [hostile, wiredChild] }, {});
    assert.equal(idHostile.agent, "");
    assert.equal(idHostile.source, "invalid-name");
    assert.equal(idHostile.rejected, "../operator");

    // Opt-in mode skips non-opted-in workspacePaths[0] and resolves opted-in workspacePaths[1].
    const cfg = makeTempDir();
    writeFileSync(join(cfg, "agy-workspaces.txt"), `${wiredChild}\n`);
    const idOpt = resolveIdentity(
      { workspacePaths: [otherWired, wiredChild] },
      { AGENTBUS_CONFIG_DIR: cfg, AGENTBUS_AGY_OPT_IN_ONLY: "1" },
    );
    assert.equal(idOpt.agent, "stabilize-auditor-1");
    assert.equal(idOpt.workspace, wiredChild);
  });

  it("reads bound key from keys/<agent>.env before env fallback", () => {
    const cfg = makeTempDir();
    mkdirSync(join(cfg, "keys"), { recursive: true });
    writeFileSync(
      join(cfg, "keys", "builder-1.env"),
      '# comment\nexport AGENTBUS_API_KEY="ab_sk_123_bound"\nAGENTBUS_AGENT=builder-1\n',
    );
    const k = resolveKey("builder-1", {
      AGENTBUS_CONFIG_DIR: cfg,
      AGENTBUS_API_KEY: "ab_sk_env_fallback",
    });
    assert.equal(k.key, "ab_sk_123_bound");
    assert.equal(k.source, "keyfile");

    const k2 = resolveKey("other-agent", {
      AGENTBUS_CONFIG_DIR: cfg,
      AGENTBUS_API_KEY: "ab_sk_env_fallback",
    });
    assert.equal(k2.key, "ab_sk_env_fallback");
    assert.equal(k2.source, "env");
    assert.equal(parseEnvApiKey("AGENTBUS_API_KEY='ab_sk_single'"), "ab_sk_single");
  });

  it("verifies bound session keys, rejects full/admin scope, and caches per key hash", async () => {
    assert.deepEqual(
      keyBindingVerdict({ key: { bound_agents: ["a1"], scope: "send" } }, 0, "a1"),
      { ok: true, unknown: false, detail: "" },
    );
    assert.equal(
      keyBindingVerdict({ key: { bound_agents: ["a1"], scope: "full" } }, 0, "a1").ok,
      false,
    );
    assert.equal(
      keyBindingVerdict({ key: { bound_agents: ["a1"], scope: "admin" } }, 0, "a1").ok,
      false,
    );
    assert.equal(
      keyBindingVerdict({ key: { bound_agents: ["other"], scope: "send" } }, 0, "a1").ok,
      false,
    );
    assert.equal(keyBindingVerdict(null, 1, "a1").unknown, true);

    const stateDir = makeTempDir();
    let calls = 0;
    const run = async () => {
      calls += 1;
      return {
        code: 0,
        stdout: JSON.stringify({ key: { bound_agents: ["a1"], scope: "send" } }),
        stderr: "",
      };
    };
    const v1 = await verifyKeyBinding("a1", "ab_sk_key_1", { stateDir, run, now: 1000 });
    assert.equal(v1.ok, true);
    assert.equal(v1.cached, false);
    const v2 = await verifyKeyBinding("a1", "ab_sk_key_1", { stateDir, run, now: 2000 });
    assert.equal(v2.ok, true);
    assert.equal(v2.cached, true);
    assert.equal(calls, 1);
    // Rotating key invalidates cache immediately.
    const v3 = await verifyKeyBinding("a1", "ab_sk_key_2", { stateDir, run, now: 2500 });
    assert.equal(v3.cached, false);
    assert.equal(calls, 2);
  });
});
