// test-budget:allow-standalone-db: fork-only caught RED; the owning suite (agent-directory-remote-checkpoint-lock.test.ts) is an upstream file that fork cases may not extend
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { execFile as execFileCallback } from "node:child_process";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, authUsers, closeFileStorageDb, companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRuns,
  principalPermissionGrants } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentInstructionWorkingCopyService } from "../services/agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";

const execFile = promisify(execFileCallback);

// A low-trust run may read but not change its agent files. Its warm checkpoint used to ask for commit authority even
// for an unchanged copy, so every warm turn was refused and its session closed before the run could reply.
describe("low-trust warm agent files", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string, companyId: string, agentId: string, userId: string, root: string, remoteCwd: string, environmentId: string;
  const entryFile = "AGENTS.md";
  const lowTrustPermissions = () => ({ trustPreset: "low_trust_review", authorizationPolicy: {
    trustBoundary: { mode: "low_trust_review", companyId, rootIssueId: randomUUID() } } });

  // The sandbox runner runs the real commands in a local directory standing in for the sandbox.
  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      const startedAt = new Date().toISOString();
      const env = { ...process.env, ...input.env };
      const args = [...(input.args ?? [])];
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

  async function warmRemoteRun(reuseRunId?: string) {
    const executionTarget = { kind: "remote" as const, transport: "sandbox" as const, environmentId, leaseId: randomUUID(), remoteCwd, runner };
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", responsibleUserId: userId });
    await db.insert(environmentLeases).values({ id: executionTarget.leaseId, companyId, environmentId,
      heartbeatRunId: runId, provider: "daytona", providerLeaseId: "checkpoint-fixture-allocation" });
    const copies = agentInstructionWorkingCopyService(db);
    const copy = (await copies.prepare({ companyId, agentId, runId, cwd: home, target: executionTarget, warm: true, reuseRunId }))!;
    return { copies, copy, executionTarget };
  }
  const setAside = async (executionRoot: string) => (await fs.readdir(path.dirname(executionRoot)))
    .filter(name => name.startsWith(`${path.basename(executionRoot)}.refused-`)).map(name => path.join(path.dirname(executionRoot), name));

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("low-trust-warm-agent-files-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    if (db) { await closeFileStorageDb(db, 1); await db.$client.end({ timeout: 1 }); }
    await database?.cleanup();
  });
  beforeEach(async () => {
    home = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "low-trust-warm-agent-files-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID(); environmentId = randomUUID();
    root = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Reviewer", adapterConfig: {} });
    remoteCwd = path.join(home, "remote-task");
    await fs.mkdir(remoteCwd, { recursive: true });
    await db.insert(companies).values({ id: companyId, name: "Low-trust warm agent files", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(authUsers).values({ id: userId, name: "Editor", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", permissions: lowTrustPermissions(),
      adapterConfig: { instructionsBundleMode: "managed", instructionsRootPath: root, instructionsEntryFile: entryFile } });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: userId, membershipRole: "operator" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId,
      permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
    await db.insert(environments).values({ id: environmentId, name: `Low-trust fixture ${environmentId}`, driver: "sandbox" });
    await fs.mkdir(root, { recursive: true });
    await fs.writeFile(path.join(root, entryFile), "# Policy\n");
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    await fs.rm(home, { recursive: true, force: true });
  });

  it("keeps a low-trust run's unchanged warm copy without a save it may not make", async () => {
    const { copies, copy, executionTarget } = await warmRemoteRun();
    const saved = await copies.checkpointWarm({ companyId, runId: copy.runId, target: executionTarget });
    expect(saved, JSON.stringify({ code: saved?.errorCode, message: saved?.errorMessage }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "unchanged" } });
    expect(await setAside(copy.executionRoot)).toEqual([]);
    expect(await fs.readFile(path.join(root, entryFile), "utf8")).toBe("# Policy\n");
  });

  it("puts a refused low-trust edit back to the saved files, keeps it aside and keeps the warm copy", async () => {
    const { copies, copy, executionTarget } = await warmRemoteRun();
    await fs.writeFile(path.join(copy.executionRoot, entryFile), "# Policy\nLow-trust self-edit\n");
    await fs.writeFile(path.join(copy.executionRoot, "added.txt"), "added by the run\n");
    const saved = await copies.checkpointWarm({ companyId, runId: copy.runId, target: executionTarget });
    expect(saved, JSON.stringify({ code: saved?.errorCode, message: saved?.errorMessage }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "refused", refusedSave: {
        refusal: expect.stringContaining("low-trust run cannot change persistent agent instructions"), setAsideRoot: expect.any(String) } } });
    expect(await fs.readFile(path.join(copy.executionRoot, entryFile), "utf8")).toBe("# Policy\n");
    await expect(fs.stat(path.join(copy.executionRoot, "added.txt"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(await fs.readFile(path.join(root, entryFile), "utf8")).toBe("# Policy\n");
    await expect(fs.stat(path.join(root, "added.txt"))).rejects.toMatchObject({ code: "ENOENT" });
    // The refused files are kept aside in the sandbox, as a failed save's copy is, never deleted, where the copy says.
    const [kept] = await setAside(copy.executionRoot);
    expect(saved?.receipt?.refusedSave).toMatchObject({ setAsideRoot: kept, copyRoot: copy.executionRoot, verified: true });
    expect(await fs.readFile(path.join(kept, entryFile), "utf8")).toBe("# Policy\nLow-trust self-edit\n");
    expect(await fs.readFile(path.join(kept, "added.txt"), "utf8")).toBe("added by the run\n");
    // The next warm turn of the same copy keeps it cleanly: nothing of the refused edit is left to carry.
    const next = await copies.checkpointWarm({ companyId, runId: copy.runId, target: executionTarget });
    expect(next).toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "unchanged" } });
  });

  // Never-OK guard: a refused low-trust edit stays unsaved even when a later run that may save takes the warm copy over.
  it("never saves a refused low-trust edit through a later run that may save", async () => {
    const refusedRun = await warmRemoteRun();
    await fs.writeFile(path.join(refusedRun.copy.executionRoot, entryFile), "# Policy\nLow-trust self-edit\n");
    const refused = await refusedRun.copies.checkpointWarm({ companyId, runId: refusedRun.copy.runId, target: refusedRun.executionTarget });
    expect(refused).toMatchObject({ state: "warm_saved", receipt: { checkpointState: "refused",
      refusedSave: { refusal: expect.stringContaining("low-trust run cannot change persistent agent instructions") } } });
    // The agent is no longer low trust: its next run may save, and it takes the same warm copy over.
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, agentId));
    const next = await warmRemoteRun(refusedRun.copy.runId);
    expect(next.copy.executionRoot).toBe(refusedRun.copy.executionRoot);
    expect(next.copy.receipt?.refusedSave).toBeUndefined();
    // What the heartbeat reads to tell this turn once that the previous change was refused and put back.
    expect(next.copy.receipt?.checkpointState).toBe("refused");
    // It makes its own, allowed change, which is saved; the refused edit is not part of it.
    await fs.writeFile(path.join(next.copy.executionRoot, "owner-notes.md"), "allowed change\n");
    expect(await next.copies.checkpointWarm({ companyId, runId: next.copy.runId, target: next.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "saved" } });
    expect(await next.copies.collectStopped({ companyId, runId: next.copy.runId, target: next.executionTarget }))
      .toMatchObject({ state: "unchanged", errorCode: null });
    expect(await fs.readFile(path.join(root, "owner-notes.md"), "utf8")).toBe("allowed change\n");
    expect(await fs.readFile(path.join(root, entryFile), "utf8")).toBe("# Policy\n");
    // The refused run's own record still names its refusal.
    expect((await refusedRun.copies.get(companyId, refusedRun.copy.runId))?.receipt?.refusedSave).toMatchObject({
      refusal: expect.stringContaining("low-trust run cannot change") });
  });

  // A move that fails part-way stops the put-back before the upload, which would replace what is left in the copy:
  // nothing is lost, the files already moved are where the copy says, and the run falls back to today's collection.
  it("keeps every refused file when moving them aside fails part-way", async () => {
    const { copies, copy, executionTarget } = await warmRemoteRun();
    await fs.writeFile(path.join(copy.executionRoot, entryFile), "# Policy\nLow-trust self-edit\n");
    const pinned = path.join(copy.executionRoot, "notes");
    await fs.mkdir(pinned);
    await fs.writeFile(path.join(pinned, "kept.txt"), "kept\n");
    // A directory without write permission cannot be moved to another parent.
    await fs.chmod(pinned, 0o500);
    try {
      const saved = await copies.checkpointWarm({ companyId, runId: copy.runId, target: executionTarget });
      expect(saved).toMatchObject({ errorCode: "AGENT_FILES_CHECKPOINT_UNSTABLE", errorMessage: expect.stringContaining("Agent-file save rejected") });
      const [kept] = await setAside(copy.executionRoot);
      expect(saved?.receipt?.refusedSave).toMatchObject({ setAsideRoot: kept, copyRoot: copy.executionRoot, verified: false });
      // The provider stops and the copy is collected: an unproven put-back is no ordinary save. Both places and the
      // record of them are kept for recovery, whatever the remaining copy hashes to.
      const collected = await copies.collectStopped({ companyId, runId: copy.runId, target: executionTarget });
      expect(collected).toMatchObject({ state: "unavailable", errorCode: "AGENT_FILES_SAVE_FAILED",
        errorMessage: expect.stringContaining("(not verified)"),
        receipt: { refusedSave: { setAsideRoot: kept, copyRoot: copy.executionRoot, verified: false } } });
      expect(await fs.readFile(path.join(pinned, "kept.txt"), "utf8")).toBe("kept\n");
      const movedEntry = await fs.readFile(path.join(kept, entryFile), "utf8").catch(() => null);
      const leftEntry = await fs.readFile(path.join(copy.executionRoot, entryFile), "utf8").catch(() => null);
      expect([movedEntry, leftEntry]).toContain("# Policy\nLow-trust self-edit\n");
      expect(await fs.readFile(path.join(root, entryFile), "utf8")).toBe("# Policy\n");
    } finally { await fs.chmod(pinned, 0o700); }
  });

  // Only the low-trust refusal is final. A refusal for another reason (here the person the run acts for lost the
  // grant) still fails the checkpoint and keeps the edit pending, as before.
  it("keeps any other refused save failing, with the edit left in place", async () => {
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, agentId));
    const { copies, copy, executionTarget } = await warmRemoteRun();
    await fs.writeFile(path.join(copy.executionRoot, entryFile), "# Policy\nPending edit\n");
    await db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.principalId, userId));
    const saved = await copies.checkpointWarm({ companyId, runId: copy.runId, target: executionTarget });
    expect(saved).toMatchObject({ errorCode: "AGENT_FILES_CHECKPOINT_UNSTABLE", errorMessage: expect.stringContaining("Agent-file save rejected") });
    expect(saved?.receipt?.checkpointState).not.toBe("refused");
    expect(await fs.readFile(path.join(copy.executionRoot, entryFile), "utf8")).toBe("# Policy\nPending edit\n");
    expect(await setAside(copy.executionRoot)).toEqual([]);
    expect(await fs.readFile(path.join(root, entryFile), "utf8")).toBe("# Policy\n");
  });
});
