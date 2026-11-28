import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
const command = promisify(execFile);
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, companies, completionContracts, createDb, environments, environmentLeases, executionWorkspaces,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, workspaceOperations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { assertSyncOperationsConfined, type SandboxSyncOperation } from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { environmentService } from "../environments.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { environmentRuntimeService, type EnvironmentRuntimeService } from "../environment-runtime.js";
import * as targets from "../environment-execution-target.js";
import { hasPendingRunCleanup } from "../execution-blocker.js";
import { nativeWorkspaceSyncRetentionService } from "./native-workspace-sync-retention.js";
import { prepareNativeWorkspaceSync, resumeNativeWorkspaceSync, nativeWorkspaceSyncInternals } from "./native-workspace-sync.js";
import { attemptNativeWorkspaceFinalization } from "./native-workspace-finalizer.js";
import { nativeWorkspaceFinalizationWork } from "./native-workspace-finalization-work.js";
import { nativeWorkspaceExportPendingForResource } from "./native-workspace-finalization-state.js";
import { capturedCopyBackLeaseMayContinue, markNativeWorkspaceCopyBackTransferred, nativeCopyBackTransferPendingForLease,
  publishNativeWorkspaceCopyBack, readNativeWorkspaceCopyBack, settleNativeWorkspaceCopyBack } from "./native-workspace-copy-back.js";

function gate() { let resolve!: () => void; const promise = new Promise<void>(r => { resolve = r; }); return { promise, resolve }; }

describe("workspace-owned copy-back after a settled turn", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, home: string;
  beforeAll(async () => {
    home = await fs.mkdtemp(path.join(os.tmpdir(), "native-detached-copy-"));
    vi.stubEnv("PAPERCLIP_HOME", home); vi.stubEnv("PAPERCLIP_INSTANCE_ID", "test");
    vi.stubEnv("WORKSPACE_OPERATION_LOG_BASE_PATH", path.join(home, "logs"));
    database = await startEmbeddedPostgresTestDatabase("native-detached-copy-"); db = createDb(database.connectionString, { maxConnections: 8 });
  }, 30_000);
  afterEach(() => vi.restoreAllMocks());
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); vi.unstubAllEnvs(); await fs.rm(home, { recursive: true, force: true }); });

  async function fixture(git = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Copy-back invariants", issuePrefix: `CB${companyId.slice(0, 5)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Local boundary", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the conversation and its files", assigneeAgentId: agentId, status: "in_progress" });
    const root = path.join(home, companyId), host = path.join(root, "host"), box = path.join(root, "box");
    await fs.mkdir(host, { recursive: true }); await fs.mkdir(box);
    await fs.writeFile(path.join(host, "file"), "old\n");
    if (git) {
      for (const args of [["init", "-q"], ["config", "user.name", "Local copy proof"], ["config", "user.email", "copy-proof@paperclip.test"],
        ["add", "."], ["commit", "-qm", "old"]]) await command("git", ["-C", host, ...args]);
    }
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
      name: "Task-owned workspace", cwd: host, providerRef: host, providerType: "local_fs", mode: "isolated_workspace", strategyType: "directory", status: "active" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const [environment] = await db.insert(environments).values({ name: companyId, driver: "sandbox", status: "active", config: { provider: "fake", image: "fake:test", reuseLease: true } }).returning();
    const providerLeaseId = randomUUID();
    const service = environmentService(db);
    const runner: CommandManagedRuntimeRunner = {
      execute: input => new Promise((resolve, reject) => {
        const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, env: { ...process.env, ...input.env }, timeout: input.timeoutMs, maxBuffer: 32 * 1024 * 1024 },
          (error, stdout, stderr) => resolve({ exitCode: error ? typeof error.code === "number" ? error.code : 1 : 0,
            signal: error?.signal ?? null, timedOut: error?.killed ?? false, stdout, stderr, pid: null, startedAt: null }));
        child.stdin?.on("error", (e: NodeJS.ErrnoException) => { if (e.code !== "EPIPE") reject(e); }); child.stdin?.end(input.stdin ?? "");
      }),
    };
    const transfer = async (operations: SandboxSyncOperation[], outbound = false) => {
      assertSyncOperationsConfined(operations, outbound ? { sourceRoots: [box], targetRoots: [os.tmpdir()] } : { sourceRoots: [os.tmpdir()], targetRoots: [box] });
      for (const operation of operations) {
        for (const file of operation.files) {
          await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
          await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        }
        for (const command of operation.postUploadCommands ?? []) {
          const result = await runner.execute({ command: "sh", args: ["-c", command.command], cwd: command.cwd ?? box, timeoutMs: command.timeoutMs });
          if (result.exitCode !== 0) throw new Error(result.stderr);
        }
      }
      return { operations: operations.map(op => ({ operationId: op.operationId, filesTransferred: op.files.length, bytesTransferred: 0 })) };
    };
    runner.syncIn = operations => transfer(operations); runner.syncOut = operations => transfer(operations, true);
    let revision = 0;
    async function turn(previousLeaseId?: string) {
      const runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: ++revision, schemaVersion: "paperclip.completion-contract.v1",
        policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, completionContractId: contractId, runtimeMode: "native", status: "succeeded", finishedAt: new Date() });
      const lease = await service.acquireLease({ companyId, environmentId: environment.id, executionWorkspaceId: workspaceId, issueId,
        heartbeatRunId: runId, leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId,
        replacesReusableLeaseId: previousLeaseId, metadata: { agentId, remoteCwd: box } });
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", leaseId: lease.id, providerKey: "fake", remoteCwd: box,
        runner, timeoutMs: 30_000, sandboxLeaseAcquisition: { outcome: previousLeaseId ? "resumed" : "created", providerLeaseId } };
      const prepared = (await prepareNativeWorkspaceSync({ db, runId, companyId, workspaceId, workspaceLocalDir: host, target, lease }))!;
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
        serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId });
      return { runId, lease, prepared, target };
    }
    async function capture(t: Awaited<ReturnType<typeof turn>>) {
      const checkpoint = await t.prepared.captureCopyBack!(); expect(checkpoint).not.toBeNull();
      return publishNativeWorkspaceCopyBack(db, { companyId, runId: t.runId, workspaceId, leaseId: t.lease.id, providerLeaseId, ...checkpoint! });
    }
    return { companyId, agentId, issueId, workspaceId, host, box, providerLeaseId, runner, turn, capture };
  }

  it.each(["pending", "saved"] as const)("uses the captured box END, never stale inbound host bytes, whether admission races %s", async state => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "turn one\n"); await f.capture(first);
    if (state === "saved") {
      await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    }
    const next = await f.turn(first.lease.id);
    expect(next.prepared.mode).toBe("adopt_remote");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("turn one\n");
    const descriptor = await nativeWorkspaceSyncInternals.readDescriptor({ runId: next.runId, reference: next.prepared.reference });
    const previousDescriptor = await nativeWorkspaceSyncInternals.readDescriptor({ runId: first.runId, reference: first.prepared.reference });
    expect(descriptor.descriptor.baselineSha256).not.toBe(previousDescriptor.descriptor.baselineSha256);
    await fs.writeFile(path.join(f.box, "file"), "turn two\n"); await f.capture(next);
    if (state === "pending") { await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target }); await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId); }
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn one\n");
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target }); await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn two\n");
  });

  it("replays two captured Git deltas in order while the next commit advances the live repository", async () => {
    const f = await fixture(true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "commit one\n");
    await command("git", ["-C", f.box, "add", "."]);
    await command("git", ["-C", f.box, "-c", "user.name=Local", "-c", "user.email=copy-proof@paperclip.test", "commit", "-qm", "one"]);
    const firstHead = (await command("git", ["-C", f.box, "rev-parse", "HEAD"])).stdout.trim();
    await f.capture(first);
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "commit two\n");
    await command("git", ["-C", f.box, "add", "."]);
    await command("git", ["-C", f.box, "-c", "user.name=Local", "-c", "user.email=copy-proof@paperclip.test", "commit", "-qm", "two"]);
    const nextHead = (await command("git", ["-C", f.box, "rev-parse", "HEAD"])).stdout.trim();
    await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    expect((await command("git", ["-C", f.host, "rev-parse", "HEAD"])).stdout.trim()).toBe(firstHead);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("commit one\n");
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect((await command("git", ["-C", f.host, "rev-parse", "HEAD"])).stdout.trim()).toBe(nextHead);
    expect((await command("git", ["-C", f.host, "status", "--porcelain"])).stdout.trim()).toBe("");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("commit two\n");
  });

  it("serializes real durable copy jobs, not the next turn's file edits or admission", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "one\n"); await f.capture(first);
    const next = await f.turn(first.lease.id);
    const transferStarted = gate(), finishTransfer = gate();
    const original = f.runner.syncOut!;
    f.runner.syncOut = async (operations, options) => {
      if (operations.some(op => op.files.some(file => file.sourcePath.endsWith("/output")))) { transferStarted.resolve(); await finishTransfer.promise; }
      return original(operations, options);
    };
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockImplementation(async input => input.leaseId === first.lease.id ? first.target : next.target);
    const runtime = {} as EnvironmentRuntimeService;
    const copying = attemptNativeWorkspaceFinalization({ db, runId: first.runId, environmentRuntime: runtime });
    await transferStarted.promise;
    try {
      // Model work and capture N+1 do not wait for the held N transfer.
      expect(await hasPendingRunCleanup(db, f.companyId, first.runId)).toBe(false);
      await fs.writeFile(path.join(f.box, "file"), "two\n"); await f.capture(next);
      const second = await attemptNativeWorkspaceFinalization({ db, runId: next.runId, environmentRuntime: runtime });
      expect(second.kind).toBe("retry");
      expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, next.runId))).toHaveLength(0);
    } finally { finishTransfer.resolve(); expect((await copying).kind).toBe("completed"); }
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("one\n");
    expect((await attemptNativeWorkspaceFinalization({ db, runId: next.runId, environmentRuntime: runtime })).kind).toBe("completed");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("two\n");
  });

  it("a synchronous successor fallback cannot overtake an earlier frozen copy", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "one\n"); await f.capture(first);
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "two\n");
    // Deliberately omit capture N+1, as when sparse support becomes unavailable.
    await expect(next.prepared.restoreWorkspace()).rejects.toThrow("native_copy_back_predecessor_pending");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect((await attemptNativeWorkspaceFinalization({ db, runId: next.runId, environmentRuntime: {} as EnvironmentRuntimeService })).kind).toBe("retry");
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    await next.prepared.restoreWorkspace();
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("two\n");
  });

  it("a synchronous fallback advances the baseline before a later sparse turn", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "one\n"); await f.capture(first);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    const fallback = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "two\n");
    await fallback.prepared.restoreWorkspace();
    // The ordinary synchronous run releases its logical lease after saving.
    await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, fallback.lease.id));
    const next = await f.turn(fallback.lease.id);
    // This boundary fixture does not inherit the fallback lease's warm stamp;
    // host_current is now safe because that synchronous copy was fully saved.
    expect(next.prepared.mode).toBe("host_current");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("two\n");
    await fs.writeFile(path.join(f.box, "file"), "three\n"); await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("three\n");
  });

  it("pins the physical sandbox across a logical lease handoff until every source transfer finishes", async () => {
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    expect(await capturedCopyBackLeaseMayContinue(db, { companyId: f.companyId, leaseId: first.lease.id, workspaceId: f.workspaceId, issueId: f.issueId, runId: first.runId })).toBe(true);
    const next = await f.turn(first.lease.id);
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, first.lease.id)))[0].status).toBe("expired");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, next.lease.id)).toBe(true);
    expect(await nativeWorkspaceExportPendingForResource(db, next.lease, next.runId, { allowCapturedContinuation: true })).toBe(false);
    const runtime = environmentRuntimeService(db);
    for (const disposition of ["keep_running", "stop_and_retain", "destroy"] as const) {
      expect(await runtime.releaseRunLeases(next.runId, "released", undefined, disposition)).toEqual([]);
    }
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, next.lease.id)))[0].status).toBe("active");
    await markNativeWorkspaceCopyBackTransferred(db, f.companyId, first.runId);
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, next.lease.id)).toBe(false);
    expect(await capturedCopyBackLeaseMayContinue(db, { companyId: randomUUID(), leaseId: next.lease.id, workspaceId: f.workspaceId, issueId: f.issueId, runId: next.runId })).toBe(false);
  });

  it("lost source records one incomplete fact and system notice, retains last whole bytes, never rewrites the settled result", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "not transferred\n"); const copy = await f.capture(first);
    const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockResolvedValue(first.target);
    f.runner.syncOut = async () => { throw new Error("daytona_sandbox_not_found"); };
    const work = nativeWorkspaceFinalizationWork(db, { environmentRuntime: {} as EnvironmentRuntimeService, onWorkspaceSettled: vi.fn(async () => {}) });
    const [entry] = await work.load({ companyId: f.companyId }); expect(entry).toBeTruthy();
    expect(await work.check(entry)).toBeNull();
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(workspace.metadata?.copyBack).toEqual({ state: "incomplete", runId: first.runId, startedAt: copy.startedAt,
      finishedAt: expect.any(String), lastWholeCopyAt: copy.lastWholeCopyAt, reason: "sandbox_copy_unavailable" });
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(after.status).toBe(before.status); expect(after.sessionIdAfter).toBe(before.sessionIdAfter); expect(after.resultJson).toEqual(before.resultJson);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.runId)))[0].phase).toBe("committed");
    const notices = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(notices).toHaveLength(1); expect(notices[0].body).toContain("Some files from the last turn could not be saved");
    expect(notices[0].body).toContain(copy.lastWholeCopyAt!);
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "another failure", permanent: true });
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(1);
    await expect(f.turn(first.lease.id)).rejects.toThrow();
  });

  it("an incomplete successor reports a predecessor saved after its capture, not a stale last-whole time", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "whole predecessor\n"); await f.capture(first);
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "unsaved successor\n"); const pending = await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    const saved = await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    expect(saved!.lastWholeCopyAt).not.toBe(pending.lastWholeCopyAt);
    const incomplete = await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId, { reason: "sandbox_copy_unavailable", permanent: true });
    expect(incomplete!.lastWholeCopyAt).toBe(saved!.lastWholeCopyAt);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("whole predecessor\n");
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId)))[0].body).toContain(saved!.lastWholeCopyAt!);
  });

  it.each(["saved", "incomplete"] as const)("publishes one live issue refresh after the %s transition commits, none on replay", async state => {
    const f = await fixture(), first = await f.turn();
    const events: Array<{ payload: Record<string, unknown> }> = [];
    const unsubscribe = subscribeCompanyLiveEvents(f.companyId, event => { if (event.type === "activity.logged") events.push(event); });
    try {
      await f.capture(first);
      expect(events).toHaveLength(1);
      expect(events[0].payload).toMatchObject({ action: "issue.updated", entityType: "issue", entityId: f.issueId,
        details: { executionWorkspaceId: f.workspaceId, copyBackState: "pending" } });
      events.length = 0;
      const failure = state === "incomplete" ? { reason: "workspace_copy_failed", permanent: true } : undefined;
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, failure);
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
      expect((workspace.metadata?.copyBack as { state: string }).state).toBe(state);
      expect(events).toHaveLength(1);
      expect(events[0].payload).toMatchObject({ action: "issue.updated", entityId: f.issueId, details: { copyBackState: state } });
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, failure);
      expect(events).toHaveLength(1);
    } finally { unsubscribe(); }
  });

  it("retention cannot remove a pending checkpoint or the last captured baseline of an idle conversation", async () => {
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    await db.update(heartbeatRuns).set({ finishedAt: new Date("2020-01-01") }).where(eq(heartbeatRuns.id, first.runId));
    const retention = nativeWorkspaceSyncRetentionService(db, { now: () => new Date("2040-01-01"), dryRun: true });
    const result = await retention.tick({ maxEntries: 200 });
    expect(result.skipped.copy_back_baseline_owned).toBeGreaterThan(0);
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, first.runId)));
    expect(readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("pending");
  });
});
