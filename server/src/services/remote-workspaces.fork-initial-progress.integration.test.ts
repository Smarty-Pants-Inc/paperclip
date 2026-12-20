// test-budget:allow-standalone-db: observe the committed operation from a second connection before capture; the workspace suite is upstream.
import { spawnSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { copyFile, mkdir, mkdtemp, rename, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentLease } from "@paperclipai/shared";
import { agents, companies, createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, startEmbeddedPostgresTestDatabase, workspaceOperations } from "@paperclipai/db";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { readFailedPreparationSettlement } from "./failed-preparation-settlement.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { assertNativeSessionPreparationAuthority } from "./native-runtime/native-execution-lease.js";
import { currentNativeControllerIdentity } from "./native-runtime/native-restart-recovery.js";
import { runAsRunAttemptOwner, runInRunAttemptScope } from "./run-attempt-owner.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { prepareRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

it.each(["first save", "takeover", "reopen", "failed preparation"])("shows one initial save before capture: %s", async scenario => {
  const postgres = await startEmbeddedPostgresTestDatabase("initial-save-progress-", { localOnly: true });
  const db = createDb(postgres.connectionString), reader = createDb(postgres.connectionString);
  const root = await mkdtemp(join(tmpdir(), "initial-save-progress-"));
  try {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE", "false");
    const storage = createStorageService(createLocalDiskStorageProvider(join(root, "objects")));
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    const environmentId = randomUUID(), providerLeaseId = randomUUID(), remoteCwd = join(root, "box");
    await mkdir(remoteCwd);
    await db.insert(companies).values({ id: companyId, name: "Preparation", issuePrefix: "PREP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "First save", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "running", executionStage: "preparing" });
    await db.insert(environments).values({ id: environmentId, name: "Box", driver: "sandbox" });
    const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, issueId, heartbeatRunId: runId,
      provider: "boat", providerLeaseId, status: "active" }).returning();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId,
      mode: "isolated_workspace", strategyType: "project_primary", providerType: "cloud_sandbox", name: "New folder",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null,
        source: { kind: "empty" }, location: null, writerRunId: runId, dirty: false } } }).returning();

    // Run the actual archive helper and transfer its file between independent temporary roots.
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => ({
      operations: await Promise.all(operations.map(async op => {
        let bytesTransferred = 0;
        for (const file of op.files) {
          await mkdir(dirname(file.targetPath), { recursive: true });
          await copyFile(file.sourcePath, file.targetPath);
          bytesTransferred += (await stat(file.targetPath)).size;
        }
        return { operationId: op.operationId, filesTransferred: op.files.length, bytesTransferred };
      })),
    });
    const timeline = () => reader.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    let observed: { operationId: string; events: Awaited<ReturnType<typeof timeline>> } | undefined;
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, leaseId: lease!.id,
      runner: { syncIn: transfer, syncOut: transfer, async execute({ command, args, cwd, env, stdin, timeoutMs }) {
        if (!observed) {
          const [pending] = await reader.select({ operationId: workspaceOperations.id }).from(workspaceOperations)
            .innerJoin(executionWorkspaceSnapshots, eq(executionWorkspaceSnapshots.sourceOperationId, workspaceOperations.id))
            .where(and(eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.status, "running"),
              eq(executionWorkspaceSnapshots.status, "pending")));
          if (pending) observed = { ...pending, events: await timeline() };
        }
        const startedAt = new Date().toISOString();
        const result = spawnSync(command, args ?? [], { cwd: cwd ?? remoteCwd, env: { PATH: process.env.PATH, HOME: root,
          TMPDIR: root, ...env }, encoding: "utf8", input: stdin, timeout: timeoutMs });
        if (result.error) throw result.error;
        return { startedAt, pid: result.pid, exitCode: result.status, signal: result.signal, timedOut: false,
          stdout: result.stdout, stderr: result.stderr };
      } },
    };
    const input = { db, storage, target, runId, lease: lease as EnvironmentLease };
    const prepare = (assertOwned?: () => Promise<void>) => prepareRemoteWorkspace({ ...input, workspace: workspace!, assertOwned,
      // A real archive refusal, before the provider opens. Repair the name only for the retry case.
      provisionCommand: scenario === "reopen" || scenario === "failed preparation" ? "printf x > 'bad\\name'" : null });
    if (scenario === "takeover") {
      const controller = await currentNativeControllerIdentity(), leaseOwner = randomUUID();
      await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runId));
      await db.insert(nativeRunFinalizations).values({ runId, issueId, companyId, phase: "observed", controllerGeneration: 2,
        controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt,
        leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
      const check = (controllerGeneration: number) => () => assertNativeSessionPreparationAuthority({ db, companyId, runId,
        leaseOwner, controllerGeneration });
      await expect(prepare(check(1))).rejects.toThrow("native_session_lease_lost");
      expect(await reader.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, runId))).toEqual([]);
      expect(await timeline()).toEqual([]);
      // A recovery attempt starts in its own scope, even when launched inside the outgoing attempt.
      // It checks the preparation claim but has not yet bound a native event owner. A coordinator
      // lock on another connection must not block the initial operation or the sequence allocation.
      await reader.transaction(async tx => {
        await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
        await runAsRunAttemptOwner({ authorityRunId: runId, bootId: controller.bootId, generation: 1 },
          () => runInRunAttemptScope(() => prepare(check(2))));
      });
    } else if (scenario === "first save") {
      await prepare();
    } else {
      const failure = await prepare().then(() => null, (error: Error) => error);
      expect(failure?.message).toContain("remote_workspace_archive_unsupported_filename");
      const [failed] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, observed!.operationId));
      expect(failed?.status).toBe("failed");
      if (scenario === "failed preparation") {
        const settlement = async (id: string) => {
          const source = { id, companyId, agentId, error: failure!.message };
          const event = { runId: id, companyId, agentId, stream: "system" };
          await appendHeartbeatRunEvent(db, { ...event, eventType: "error", level: "error", message: source.error });
          await appendHeartbeatRunEvent(db, { ...event, eventType: "lifecycle", level: "info", message: "task.run.measured",
            payload: { phase: "task.run.measured", outcome: "failed", durationMs: 1, durableSettlement: true } });
          return readFailedPreparationSettlement(db, source);
        };
        expect.soft(observed!.events).toHaveLength(1);
        expect(await settlement(runId)).not.toBeNull();
        // The same event naming another run's operation is not proof of a safe preparation.
        const other = randomUUID();
        await db.insert(heartbeatRuns).values({ id: other, companyId, agentId, issueId, status: "failed" });
        await appendHeartbeatRunEvent(db, { runId: other, companyId, agentId, stream: "system", eventType: "lifecycle", level: "info",
          message: "Saving the initial workspace snapshot", payload: { phase: "workspace.remote.initial_save", operationId: failed!.id } });
        expect(await settlement(other)).toBeNull();
        return;
      }
    }
    const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace!.id));
    const remoteRoot = current!.cwd!;
    if (scenario === "reopen") await rename(join(remoteRoot, "bad\\name"), join(remoteRoot, "valid"));
    expect(observed).toBeDefined();
    expect.soft(observed!.events).toMatchObject([{ companyId, agentId, eventType: "lifecycle", stream: "system",
      message: "Saving the initial workspace snapshot", payload: { phase: "workspace.remote.initial_save", operationId: observed!.operationId } }]);
    const save = { ...input, workspace: current!, assertOwned: async () => {
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(row).toMatchObject({ status: "running", executionStage: "preparing", processPid: null });
    } };
    const replay = await saveRemoteWorkspace({ ...save, boundary: "initial" });
    const [snapshot] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, replay.snapshotId));
    expect(snapshot).toMatchObject({ sourceOperationId: observed!.operationId, status: "committed" });
    await writeFile(join(remoteRoot, "output.txt"), "new work");
    expect((await saveRemoteWorkspace(save)).snapshotId).not.toBe(replay.snapshotId);
    expect(await timeline()).toEqual(observed!.events);
    expect(await reader.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
      executionStartedEventPredicate()))).toEqual([]);
  } finally {
    vi.unstubAllEnvs();
    await postgres.cleanup();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
