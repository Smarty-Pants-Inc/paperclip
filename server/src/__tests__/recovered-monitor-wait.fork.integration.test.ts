import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { readIssueMonitorDeferral } from "../services/heartbeat/issue-monitor-deferral.js";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, environmentLeases, environments, heartbeatRuns, issueRecoveryActions,
  issueComments, issueRelations, issues, nativeRunFinalizations, nativeRunResults, plugins, statusDecisions, workAssessments } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "../services/issue-monitors.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { withNativeWorkspaceFinalizationOwnership } from "../services/native-runtime/native-workspace-finalization-ownership.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { resumePreservedResultFinalization } from "../services/preserved-result-finalization.js";
import { finalizeNativeRun, recordNativeFinalizationFailure, recoverCommittedNativeChatResponse } from "../services/native-runtime/native-run-finalizer.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../services/remote-workspaces.js";
import { recoverRetainedWorkspace } from "../services/workspace-recovery.js";
import { verifiedWorkspaceRepairReceipt } from "../services/workspace-recovery-receipt.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

describeEmbeddedPostgres("a monitor saved before the run's workspace export failed", () => {
  const fixture = nativeRestartFixture();

  async function recover(status: "in_progress" | "in_review", scenario: string) {
    const chat = scenario === "chat" || scenario === "chat after reconciliation" || scenario === "chat with prerequisite";
    const { companyId, runtimeRoot, temporary } = fixture.current;
    // Give each claim probe its own queue, including when an earlier assertion failed.
    const agentId = ["chat with prerequisite", "board block", "board answer"].includes(scenario) ? randomUUID() : fixture.current.agentId;
    const db = createDb(temporary.connectionString);
    if (agentId !== fixture.current.agentId) await db.insert(agents).values({ id: agentId, companyId,
      name: `Monitor ${agentId}`, role: "engineer", status: "active", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    const { runId, issueId, native } = await fixture.seedRun(randomUUID(), db, { agentId });
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
    const endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
    onTestFinished(() => { vi.unstubAllEnvs(); });
    if (endpoint) {
      if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint)) throw new Error("Expected an isolated local S3 endpoint");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
    } else {
      // The same S3 driver and SDK, pointed at the repository's loopback HTTP boundary.
      const { server, snapshot } = createMaintenanceS3Boundary();
      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(0, "127.0.0.1", resolve);
      });
      onTestFinished(async () => { await server[Symbol.asyncDispose](); expect(snapshot().errors).toEqual([]); });
      const address = server.address();
      if (!address || typeof address === "string") throw new Error("Missing loopback address");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${address.port}`);
      vi.stubEnv("AWS_ACCESS_KEY_ID", "maintenance-fixture");
      vi.stubEnv("AWS_SECRET_ACCESS_KEY", "maintenance-fixture");
      vi.stubEnv("AWS_SESSION_TOKEN", undefined);
    }
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const pluginId = randomUUID(), provider = `test-${pluginId}`, worker = "stopped-box-copyback-provider.fork.mjs";
    const manifest: PaperclipPluginManifestV1 = {
      id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Directory sandbox",
      description: "Recover a workspace", author: "Paperclip", categories: ["automation"],
      capabilities: ["environment.drivers.register"], entrypoints: { worker },
      environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Directory", supportsReusableLeases: true,
        configSchema: { type: "object", properties: { reuseLease: { type: "boolean" } } } }],
    };
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "directory-sandbox",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    const manager = createPluginWorkerManager();
    onTestFinished(() => manager.stopAll());
    await manager.startWorker(pluginId, { entrypointPath: join(import.meta.dirname, "fixtures", worker), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")], env: { STOPPED_BOX_PROVIDER_STATE_DIR: join(runtimeRoot, pluginId) },
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {} });
    const [env] = await db.insert(environments).values({ name: runId, driver: "sandbox", status: "active",
      config: { provider, reuseLease: true } }).returning();
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const binding = { companyId, issueId, agentId, runId };
    const workspace = await reserveRemoteWorkspace({ db, ...binding, environmentId: env.id, existingWorkspaceId: null,
      projectId: null, projectWorkspaceId: null, source: { kind: "empty" } });
    const acquired = await runtime.acquireRunLease({ companyId, agentId, issueId, environment: env as Environment,
      heartbeatRunId: runId, adapterType: "paperclip_runner", persistedExecutionWorkspace: { id: workspace.id, mode: "isolated_workspace" } });
    const remoteCwd = join(runtimeRoot, acquired.lease.providerLeaseId!);
    await mkdir(remoteCwd);
    const [lease] = await db.update(environmentLeases).set({ metadata: { ...acquired.lease.metadata, remoteCwd } })
      .where(eq(environmentLeases.id, acquired.lease.id)).returning();
    const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner", environment: env,
      leaseId: lease.id, leaseMetadata: lease.metadata, lease: lease as EnvironmentLease, environmentRuntime: runtime });
    const prepared = await prepareRemoteWorkspace({ db, workspace, runId, lease: lease as EnvironmentLease, target });
    await writeFile(join(prepared.remoteRoot, "work.txt"), "finished work\n");
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Member", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
    await db.update(agents).set({ status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    await db.update(issues).set({ status, responsibleUserId: userId, checkoutRunId: runId,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", conversationSessionGeneration: 1 } : {}),
    }).where(eq(issues.id, issueId));
    if (chat) {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
        conversationSessionGeneration: 1, body: "Check again later." }).returning();
      await db.update(heartbeatRuns).set({ responsibleUserId: userId,
        contextSnapshot: { issueId, source: "issue.comment", wakeCommentId: message.id, conversationSessionGeneration: 1 },
      }).where(eq(heartbeatRuns.id, runId));
    }
    const monitor = { nextCheckAt: new Date(Date.now() + 8 * 60_000).toISOString(), notes: "Check the result" };
    const response = scenario === "response_wake";
    if (!response && scenario !== "no monitor") await new PaperclipRunnerToolAuthority(db, binding).execute({
      tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "schedule", monitor },
    });
    if (scenario === "different schedule") {
      await db.transaction(async tx => {
        const [task] = await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
        const replacement = setTaskMonitorSchema.parse({ idempotencyKey: "replacement", monitor: { ...monitor,
          nextCheckAt: new Date(Date.now() + 16 * 60_000).toISOString() } });
        const patch = prepareIssueMonitorUpdate(task, replacement.monitor, { type: "board", userId });
        await tx.update(issues).set(patch).where(eq(issues.id, issueId));
      });
    }
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const resultJson = {
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" },
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Waiting for the check.",
        completionClaim: { contractRevision: native.completionContract.revision, objectiveSatisfied: false, criteria: [],
          remainingWork: response ? [] : [{ description: "Check the result", blocksCompletion: true }] },
        continuation: { kind: response ? "response_wake" : "monitor", summary: "Wait for the check", idempotencyKey: "check" },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
    };
    const canonicalSha256 = `sha256:${nativeSha256({ ...resultJson, turnId: null })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: run.completionContractSha256, canonicalSha256 })}`;
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: run.completionContractId!,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson }).returning();
    await db.update(nativeRunFinalizations).set({ phase: "result_accepted", resultId: result.id }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ nativePhase: "result_accepted" }).where(eq(heartbeatRuns.id, runId));
    const reopen = scenario === "reopened prerequisite";
    const prerequisiteId = randomUUID();
    const completed = reopen || scenario === "chat with prerequisite" || scenario === "board answer";
    if (scenario === "dependency" || completed) {
      await db.insert(issues).values({ companyId, id: prerequisiteId, title: "Review prerequisite",
        status: completed ? "done" : "todo", completedAt: completed ? new Date() : null });
      await db.insert(issueRelations).values({ companyId, issueId: prerequisiteId, relatedIssueId: issueId, type: "blocks" });
    }
    const offline = prepared.remoteRoot + ".offline";
    await rename(prepared.remoteRoot, offline);
    for (let pass = 0; pass < 3; pass++) {
      const attempt = await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId, liveHeartbeat: true },
        ownership => saveRemoteWorkspace({ db, workspace: prepared.workspace, lease: prepared.lease, target,
          runId, assertOwned: ownership.assertHeld }).catch((error: unknown) => error));
      if (!attempt.acquired) throw new Error(attempt.reason);
      expect(attempt.value).toBeInstanceOf(Error);
      await recordNativeFinalizationFailure({ db, runId, error: attempt.value, failureScope: "workspace", projectRunStatus: true });
    }
    await rename(offline, prepared.remoteRoot);
    const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted")));
    expect(action.evidence).toMatchObject({ workspaceFinalizeAttempt: 3, workspaceFinalizationBlock: { runId } });
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0];
    expect((await task()).status).toBe("blocked");
    await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    if (scenario === "person reopens" || scenario === "person blocks") {
      await issueService(db).update(issueId, { status: "in_progress", actorUserId: userId });
      if (scenario === "person blocks") await issueService(db).update(issueId, { status: "blocked", actorUserId: userId });
    }
    await recoverRetainedWorkspace({ db, companyId, issueId, runId, actionId: action.id, environmentRuntime: runtime });
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(await verifiedWorkspaceRepairReceipt(db, saved)).toBeTruthy();
    expect(await resumePreservedResultFinalization(db, companyId, runId)).toBe(true);
    if (scenario === "due" || chat || reopen) {
      // The schedule elapsed during recovery. Advance only the clock, not the receipt or monitor.
      vi.setSystemTime(new Date(Date.parse(monitor.nextCheckAt) + 1));
      onTestFinished(() => { vi.useRealTimers(); });
    }
    const settle = () => finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    if (reopen) {
      // Stop the first assessment INSERT, after arbitration read readiness but before the decision locks the task.
      const { settling } = await db.transaction(async tx => {
        await tx.execute(sql`lock table ${workAssessments} in share mode`);
        const settling = settle();
        await expect.poll(async () => {
          const [row] = await tx.execute<{ waiting: boolean }>(sql`select exists(select 1 from pg_locks
            where relation = 'work_assessments'::regclass and mode = 'RowExclusiveLock' and not granted
              and pg_backend_pid() = any(pg_blocking_pids(pid))) as waiting`);
          return row.waiting;
        }, { timeout: 10_000 }).toBe(true);
        await issueService(db).update(prerequisiteId, { status: "todo", actorUserId: userId });
        return { settling };
      });
      await settling;
    } else await settle();
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const decisions = () => db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, "monitor_wait_authority_lost"), inArray(issueRecoveryActions.status, ["active", "escalated"])));
    return { db, issueId, agentId, userId, companyId, monitor, owner, task, settle, decisions, holds, resultJson, run, prerequisiteId };
  }

  async function checkDispatch(f: Awaited<ReturnType<typeof recover>>, expected: boolean, at?: Date) {
    // Hold capacity so no provider starts. The scheduler visits the entire database;
    // count only this task's durable receipt, even if another check also came due.
    const [busy] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" }).returning();
    try {
      const heartbeat = heartbeatService(f.db);
      const tick = await heartbeat.tickIssueMonitors(at);
      if (expected) expect.soft(tick.triggered).toBeGreaterThan(0);
      await heartbeat.tickIssueMonitors(at);
      const wakes = await f.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.reason, "issue_monitor_due"), eq(agentWakeupRequests.idempotencyKey, `issue-monitor:${f.issueId}:${f.monitor.nextCheckAt}`)));
      expect(wakes.map(wake => wake.runId)).toEqual(expected ? [expect.any(String)] : []);
    } finally {
      await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    }
  }

  function board({ db, companyId, userId }: Awaited<ReturnType<typeof recover>>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "member", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "attachments")))));
    app.use(errorHandler);
    return app;
  }

  it.each(["queued", "during claim", "before checkout", "review before checkout"])("never clears a person's new block: %s", async when => {
    const f = await recover(when === "review before checkout" ? "in_review" : "in_progress", "board block");
    const { db, companyId, issueId, agentId } = f;
    const descriptor = { owner: "board", action: "Wait for sign-off" };
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `issue-monitor:${issueId}:${f.monitor.nextCheckAt}`)));
    let blocked = false;
    const block = async () => {
      if (blocked) return;
      await request(board(f)).patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
      expect(await f.task()).toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
      blocked = true;
    };
    if (when === "queued") await block();
    const attempts: string[] = [], selections: string[] = [];
    const worker = heartbeatService(db, {
      beforeChatControlRecoveryCheck: async ({ stage }) => {
        if (when === "during claim" && stage === "claim") await block();
      },
      beforeRunAttempt: async id => {
        attempts.push(id);
        if (when.endsWith("before checkout")) await block();
      },
      beforeNativeRuntimeSelection: async id => {
        selections.push(id);
        throw new Error("The stale check must not reach provider selection");
      },
    });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
    expect.soft(blocked).toBe(true);
    expect.soft(attempts).toEqual(when.endsWith("before checkout") ? [run.id] : []);
    expect.soft(selections).toEqual([]);
    expect.soft(run.status).toBe("cancelled");
    expect(await f.task()).toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
  }, 60_000);

  it("an intervening board answer does not erase a restored check's prerequisite", async () => {
    const f = await recover("in_progress", "board answer");
    const { db, companyId, issueId, agentId, userId, prerequisiteId } = f;
    const question = await issueService(db).addComment(issueId, "Is the report ready?", { userId });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      nativeSessionId: randomUUID(), runnerInstanceId: randomUUID(), status: "running", responsibleUserId: userId,
      startedAt: sql`now()`, completionContractId: f.run.completionContractId, completionContractSha256: f.run.completionContractSha256,
      contextSnapshot: { issueId, source: "issue.comment", wakeCommentId: question.id, wakeCommentIds: [question.id] } });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "automation",
      reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId, status: "claimed",
      payload: { issueId, commentId: question.id } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake.id }).where(eq(heartbeatRuns.id, runId));
    await issueService(db).checkout(issueId, agentId, ["in_progress"], runId);
    const resultJson = { terminal: f.resultJson.terminal, result: { ...f.resultJson.result, summary: "I will check again later.",
      completionClaim: { ...f.resultJson.result.completionClaim, remainingWork: [] },
      continuation: { kind: "response_wake", summary: "Wait for input", idempotencyKey: "answer" } } };
    const canonicalSha256 = `sha256:${nativeSha256({ ...resultJson, turnId: null })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: f.run.completionContractSha256, canonicalSha256 })}`;
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: f.run.completionContractId!,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "result_accepted", resultId: result.id });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [answer] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(answer.reasonCode).toBe("board_response_waiting");
    expect(await f.task()).toMatchObject({ lastStatusDecisionId: answer.id, monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    await request(board(f)).post(`/api/issues/${prerequisiteId}/comments`).send({ body: "Check this again.", reopen: true }).expect(201);
    vi.setSystemTime(new Date(Date.parse(f.monitor.nextCheckAt) + 1));
    onTestFinished(() => { vi.useRealTimers(); });
    await checkDispatch(f, false);
    const retryAt = readIssueMonitorDeferral((await f.task()).executionState, f.monitor.nextCheckAt)?.retryAt;
    expect(retryAt).toBeTruthy();
    await issueService(db).update(prerequisiteId, { status: "done", actorUserId: userId });
    vi.setSystemTime(new Date(retryAt!));
    await checkDispatch(f, true);
  }, 60_000);

  it.each(["after restoration", "after admission"])("waits for a prerequisite reopened %s before running the chat check", async when => {
    const f = await recover("in_progress", "chat with prerequisite");
    const { db, companyId, agentId, issueId, userId, prerequisiteId } = f;
    expect(await f.decisions()).toMatchObject([{ reasonCode: "scheduled_monitor_preserved" }]);
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId: f.run.id });
    const app = board(f);
    const starts: string[] = [];
    const worker = heartbeatService(db, { beforeRunAttempt: async id => {
      starts.push(id);
      await worker.cancelRun(id, "End test before a model call", { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
    } });
    if (when === "after admission") await checkDispatch(f, true);
    await request(app).post(`/api/issues/${prerequisiteId}/comments`).send({ body: "Please check this again.", reopen: true }).expect(201);
    expect((await issueService(db).getById(prerequisiteId))?.status).toBe("todo");
    if (when === "after restoration") {
      await worker.reconcileStrandedAssignedIssues({ companyId, issueId });
      await checkDispatch(f, false);
      const waiting = await f.task();
      expect(waiting).toMatchObject({ status: "in_progress", monitorNextCheckAt: new Date(f.monitor.nextCheckAt), monitorAttemptCount: 0 });
      const retryAt = readIssueMonitorDeferral(waiting.executionState, f.monitor.nextCheckAt)?.retryAt;
      expect(retryAt).toBeTruthy();
      vi.setSystemTime(new Date(retryAt!));
    } else {
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      expect(starts).toEqual([]);
    }
    await issueService(db).update(prerequisiteId, { status: "done", actorUserId: userId });
    if (when === "after restoration") await checkDispatch(f, true);
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `issue-monitor:${issueId}:${f.monitor.nextCheckAt}`)));
    expect(wakes).toHaveLength(1);
    expect(starts).toEqual([wakes[0].runId]);
  }, 60_000);

  it.each([["in_progress", "chat"], ["in_progress", "chat after reconciliation"], ["in_review", "due"],
    ["in_progress", "future"], ["in_review", "person reopens"]] as const)(
    "settles the preserved %s schedule once: %s", async (status, scenario) => {
      const f = await recover(status, scenario);
      expect.soft(f.owner).toMatchObject({ phase: "committed", failureCode: null });
      expect.soft(await f.task()).toMatchObject({ status: scenario === "person reopens" ? "in_progress" : status,
        monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
      expect.soft(await f.holds()).toHaveLength(0);
      const decisions = await f.decisions();
      expect.soft(decisions).toMatchObject([{ reasonCode: "scheduled_monitor_preserved" }]);
      await f.settle();
      expect(await f.decisions()).toEqual(decisions);
      if (scenario === "chat" || scenario === "chat after reconciliation") {
        const binding = { companyId: f.companyId, issueId: f.issueId, runId: f.run.id };
        await recoverCommittedNativeChatResponse(f.db, binding);
        await recoverCommittedNativeChatResponse(f.db, binding);
        const replies = await f.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
          eq(issueComments.createdByRunId, f.run.id), eq(issueComments.authorAgentId, f.agentId)));
        expect.soft(replies.map(reply => reply.body)).toEqual([f.resultJson.result.summary]);
      }
      if (scenario === "person reopens") {
        // The next run of the assignee completes. A further settlement of the
        // original result must not judge the old wait again or open a hold.
        const { db, companyId, issueId, agentId, run } = f;
        const runId = randomUUID();
        await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
          status: "running", completionContractId: run.completionContractId, completionContractSha256: run.completionContractSha256 });
        await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
        const resultJson = { terminal: f.resultJson.terminal, result: { ...f.resultJson.result, summary: "Here is the answer.",
          completionClaim: { ...f.resultJson.result.completionClaim, remainingWork: [] },
          continuation: { kind: "response_wake", summary: "Wait for input", idempotencyKey: "input" } } };
        const canonicalSha256 = `sha256:${nativeSha256({ ...resultJson, turnId: null })}`;
        const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: run.completionContractSha256, canonicalSha256 })}`;
        const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: run.completionContractId!,
          serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson }).returning();
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "result_accepted", resultId: result.id });
        await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
        const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        expect(next.status).toBe("succeeded");
        await f.settle();
        expect(await f.decisions()).toEqual(decisions);
        expect(await f.holds()).toHaveLength(0);
      } else {
        if (scenario === "chat after reconciliation") {
          await heartbeatService(f.db).reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
          expect.soft(await f.task()).toMatchObject({ status, conversationState: "active" });
        }
        await checkDispatch(f, scenario !== "future");
      }
    }, 60_000);

  it.each([["in_progress", "dependency"], ["in_review", "reopened prerequisite"]] as const)(
    "commits a dependency wait instead of restoring %s over a blocker: %s", async (status, scenario) => {
      const f = await recover(status, scenario);
      expect(f.owner).toMatchObject({ phase: "committed", failureCode: null });
      expect.soft(await f.task()).toMatchObject({ status: "blocked", monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
      expect(await f.decisions()).toMatchObject([{ reasonCode: "durable_dependency_blocker_bound" }]);
      expect(await f.holds()).toHaveLength(0);
      await checkDispatch(f, false);
    }, 60_000);

  it("parks the answered chat normally if a person clears the recovered schedule before reconciliation", async () => {
    const f = await recover("in_progress", "chat");
    await recoverCommittedNativeChatResponse(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.run.id });
    await f.db.transaction(async tx => {
      const [task] = await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      const patch = prepareIssueMonitorUpdate(task, null, { type: "board", userId: f.userId });
      await tx.update(issues).set(patch).where(eq(issues.id, f.issueId));
    });
    const heartbeat = heartbeatService(f.db);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    expect(await f.task()).toMatchObject({ status: "in_review", conversationState: "waiting", monitorNextCheckAt: null });
    await checkDispatch(f, false);
  }, 60_000);

  it("still settles a saved response wake without scheduling a monitor", async () => {
    const f = await recover("in_progress", "response_wake");
    expect(f.owner.phase).toBe("committed");
    expect(await f.task()).toMatchObject({ status: "in_progress", monitorNextCheckAt: null });
    expect(await f.decisions()).toMatchObject([{ reasonCode: "response_wake_waiting_for_input" }]);
  }, 60_000);

  it("settles an earlier refusal after a person reopens without creating another hold", async () => {
    const f = await recover("in_progress", "person blocks");
    expect(f.owner.failureCode).toBe("monitor_wait_authority_lost");
    await issueService(f.db).update(f.issueId, { status: "in_progress", actorUserId: f.userId });
    await f.settle();
    const settled = await f.decisions();
    expect(settled.filter(d => d.reasonCode === "scheduled_monitor_preserved")).toHaveLength(1);
    await f.settle();
    expect(await f.decisions()).toEqual(settled);
    expect(await f.holds()).toHaveLength(0);
  }, 60_000);

  it.each(["person blocks", "different schedule", "no monitor"])("does not lift an unowned or unscheduled block: %s", async scenario => {
    const f = await recover("in_progress", scenario);
    expect((await f.task()).status).toBe("blocked");
    expect(f.owner).toMatchObject({ phase: "retryable_failure", failureCode: "monitor_wait_authority_lost" });
  }, 60_000);
});
