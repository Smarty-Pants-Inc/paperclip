import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { execFile as execFileCallback } from "node:child_process";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, authUsers, closeFileStorageDb, companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRuns,
  principalPermissionGrants } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentInstructionWorkingCopyService } from "../services/agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";

const execFile = promisify(execFileCallback);

// A server with a data volume (no PAPERCLIP_EPHEMERAL_SERVER): every run of one
// agent shares one directory-merge lock, `<agent>/file-sync`.
describe("agent directory re-attach after a server restart", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string, companyId: string, agentId: string, userId: string, root: string, remoteCwd: string;
  const entryFile = "AGENTS.md";
  const calls: Array<{ directoryLockHeld: boolean }> = [];
  let gate: { opened: Promise<void>; reached: () => void } | null = null;

  // The diagnostic owner sidecar exists exactly while a holder has the lock.
  async function directoryLockHeld(): Promise<boolean> {
    const instances = path.join(home, "instances");
    for (const instance of await fs.readdir(instances).catch(() => [] as string[])) {
      const names = await fs.readdir(path.join(instances, instance, "locks", "directory-merge")).catch(() => [] as string[]);
      if (names.some(name => name.endsWith(".lock.owner.json"))) return true;
    }
    return false;
  }

  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      const startedAt = new Date().toISOString();
      const env = { ...process.env, ...input.env };
      const args = [...(input.args ?? [])];
      calls.push({ directoryLockHeld: await directoryLockHeld() });
      if (gate) {
        const current = gate;
        gate = null;
        current.reached();
        await current.opened;
      }
      if (input.stdin != null && (args[0] === "-c" || args[0] === "-lc")) {
        env.PAPERCLIP_TEST_STDIN = input.stdin;
        args[1] = `printf '%s' "$PAPERCLIP_TEST_STDIN" | (${args[1]})`;
      }
      try {
        const result = await execFile(input.command, args, { cwd: input.cwd, env, timeout: input.timeoutMs, maxBuffer: 32 * 1024 * 1024 });
        return { exitCode: 0, signal: null, timedOut: false, stdout: result.stdout, stderr: result.stderr, pid: null, startedAt };
      } catch (error) {
        const e = error as { code?: number; signal?: NodeJS.Signals; stdout?: string; stderr?: string };
        return { exitCode: typeof e.code === "number" ? e.code : 1, signal: e.signal ?? null, timedOut: false, stdout: e.stdout ?? "", stderr: e.stderr ?? "", pid: null, startedAt };
      }
    },
  };


  async function remoteRun() {
    const executionTarget = { kind: "remote" as const, transport: "sandbox" as const, environmentId: randomUUID(), leaseId: randomUUID(), remoteCwd, runner };
    await db.insert(environments).values({ id: executionTarget.environmentId, name: `Re-attach fixture ${executionTarget.environmentId}`, driver: "sandbox" });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", responsibleUserId: userId });
    await db.insert(environmentLeases).values({ id: executionTarget.leaseId, companyId, environmentId: executionTarget.environmentId,
      heartbeatRunId: runId, provider: "daytona", providerLeaseId: `reattach-fixture-${runId}` });
    const copy = (await agentInstructionWorkingCopyService(db).prepare({ companyId, agentId, runId, cwd: home, target: executionTarget }))!;
    return { copy, executionTarget };
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("agent-directory-reattach-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    if (db) { await closeFileStorageDb(db, 1); await db.$client.end({ timeout: 1 }); }
    await database?.cleanup();
  });
  beforeEach(async () => {
    home = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "agent-directory-reattach-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    calls.length = 0; gate = null;
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    root = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Owner", adapterConfig: {} });
    remoteCwd = path.join(home, "remote-task");
    await fs.mkdir(remoteCwd, { recursive: true });
    await db.insert(companies).values({ id: companyId, name: "Re-attach locking", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(authUsers).values({ id: userId, name: "Editor", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner",
      adapterConfig: { instructionsBundleMode: "managed", instructionsRootPath: root, instructionsEntryFile: entryFile } });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: userId, membershipRole: "operator" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId,
      permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
    await fs.mkdir(root, { recursive: true });
    await fs.writeFile(path.join(root, entryFile), "# Policy\n");
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    vi.resetModules();
    await fs.rm(home, { recursive: true, force: true });
  });

  it("re-attaches a cut run's intact copy while another run of the same agent holds the agent directory lock on its sandbox", async () => {
    const cut = await remoteRun();
    const other = await remoteRun();
    await fs.writeFile(path.join(other.copy.executionRoot, "memory.txt"), "other run\n");
    const before = await fs.readFile(path.join(cut.copy.localRoot, entryFile), "utf8");
    // The restarted server: no cached transport for either run.
    vi.resetModules();
    const restarted = (await import("../services/agent-instruction-working-copies.js")).agentInstructionWorkingCopyService(db);

    let open!: () => void, reached!: () => void;
    const opened = new Promise<void>(resolve => { open = resolve; });
    const reachedPromise = new Promise<void>(resolve => { reached = resolve; });
    gate = { opened, reached };
    // The other run ends its turn: its files are collected from its sandbox
    // under the agent-wide lock, and the sandbox is slow to answer.
    const collecting = restarted.collectStopped({ companyId, runId: other.copy.runId, target: other.executionTarget });
    await reachedPromise;
    try {
      expect(calls.at(-1)).toEqual({ directoryLockHeld: true });
      calls.length = 0;
      const startedAt = performance.now();
      const reattached = await restarted.prepare({ companyId, agentId, runId: cut.copy.runId, cwd: home, target: cut.executionTarget }).then(
        row => ({ state: row?.state, localRoot: row?.localRoot, executionRoot: row?.executionRoot }),
        (error: NodeJS.ErrnoException & { workspaceRestoreLock?: unknown }) => ({
          error: error.message.replace(home, "<home>").replace(/[a-f0-9]{64}/, "<key>"), code: error.code, lock: error.workspaceRestoreLock }));
      const waitedMs = Math.round(performance.now() - startedAt);
      expect(reattached).toEqual({ state: "prepared", localRoot: cut.copy.localRoot, executionRoot: cut.copy.executionRoot });
      // The lock is still held: the re-attach neither waited for it nor used the sandbox.
      expect(await directoryLockHeld()).toBe(true);
      expect(calls).toEqual([]);
      expect(waitedMs).toBeLessThan(5_000);
      expect(await fs.readFile(path.join(cut.copy.localRoot, entryFile), "utf8")).toBe(before);
    } finally { open(); }
    await expect(collecting).resolves.toMatchObject({ runId: other.copy.runId, state: "saved", errorCode: null });
    expect(await fs.readFile(path.join(root, "memory.txt"), "utf8")).toBe("other run\n");
    // The re-attached run still collects its own files through the re-bound transport.
    await fs.writeFile(path.join(cut.copy.executionRoot, "note.txt"), "cut run\n");
    await expect(restarted.collectStopped({ companyId, runId: cut.copy.runId })).resolves.toMatchObject({ state: "saved", errorCode: null });
    expect(await fs.readFile(path.join(root, "note.txt"), "utf8")).toBe("cut run\n");
  }, 90_000);
});
