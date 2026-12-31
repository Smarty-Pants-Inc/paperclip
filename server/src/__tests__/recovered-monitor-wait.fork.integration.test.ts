import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { promisify } from "node:util";
import { mkdir, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { afterAll, beforeAll, expect, it, onTestFinished, vi } from "vitest";
import { activityLog, issueTreeHolds, agents, agentWakeupRequests, authUsers, companyMemberships, createDb, environmentLeases, environments, heartbeatRuns, issueRecoveryActions, issueComments, issueRelations, issues, nativeRunFinalizations, nativeRunResults, plugins, statusDecisions, workAssessments } from "@paperclipai/db";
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
import { nativeRecoveryNoticeWork } from "../services/native-runtime/native-recovery-notice-work.js";
import { nativeResponsePresentationWork } from "../services/native-runtime/native-response-presentation-work.js";
import { reconcileNativeFinalizations } from "../services/native-runtime/native-finalization-reconciler.js";
import { finalizeNativeRun, recordNativeFinalizationFailure } from "../services/native-runtime/native-run-finalizer.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../services/remote-workspaces.js";
import { recoveryService } from "../services/recovery/service.js";
import { recoverRetainedWorkspace } from "../services/workspace-recovery.js";
import { verifiedWorkspaceRepairReceipt } from "../services/workspace-recovery-receipt.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

describeEmbeddedPostgres("a monitor saved before the run's workspace export failed", () => {
  const fixture = nativeRestartFixture();
  const newerBlock = { owner: "board", action: "Wait for sign-off" } as const;
  // The same S3 driver and SDK, pointed at the repository's loopback HTTP boundary. One server for the whole file:
  // the run log keeps the store it opened first.
  let endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT ?? "";
  let loopback: ReturnType<typeof createMaintenanceS3Boundary> | undefined;
  beforeAll(async () => {
    if (endpoint) {
      if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint)) throw new Error("Expected an isolated local S3 endpoint");
      return;
    }
    const { server } = loopback = createMaintenanceS3Boundary();
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", resolve);
    });
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Missing loopback address");
    endpoint = `http://127.0.0.1:${address.port}`;
  });
  afterAll(async () => {
    await loopback?.server[Symbol.asyncDispose]();
    expect(loopback?.snapshot().errors ?? []).toEqual([]);
  });

  // "ordinary check": the same run and the same schedule, but its files are saved the first time.
  async function recover(status: "in_progress" | "in_review", scenario: string, start?: "ordinary check" | "recovered check") {
    const chat = scenario.startsWith("chat");
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    // Ticks scan the entire database. Retire timers left by this fixture's previous case
    // before advancing time, so it cannot start an unrelated provider in the background.
    await db.update(issues).set({ monitorNextCheckAt: null }).where(eq(issues.companyId, companyId));
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Check ${agentId}`, role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    const { runId, issueId, native } = await fixture.seedRun(randomUUID(), db, { agentId });
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
    if (loopback) {
      vi.stubEnv("AWS_ACCESS_KEY_ID", "maintenance-fixture");
      vi.stubEnv("AWS_SECRET_ACCESS_KEY", "maintenance-fixture");
      vi.stubEnv("AWS_SESSION_TOKEN", undefined);
    }
    onTestFinished(() => { vi.unstubAllEnvs(); });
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
    await db.update(agents).set({ ...(start ? { defaultEnvironmentId: env.id } : {}), status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    // The settings that made this workspace. Without them, every run of the task would find changed settings.
    const executionWorkspaceSettings = { mode: "isolated_workspace", workspaceStrategy: { type: "project_primary" } };
    await db.update(issues).set({ status, responsibleUserId: userId, checkoutRunId: runId, ...(start ? { executionWorkspaceSettings } : {}),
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
    // A turn of the same task before this one. It also ended with a check, and its result is already settled.
    const earlierRunId = scenario === "earlier run" || scenario === "reused check" ? randomUUID() : null;
    if (earlierRunId) {
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running",
        contextSnapshot: { issueId }, createdAt: new Date(Date.now() - 30 * 60_000), startedAt: new Date(Date.now() - 29 * 60_000),
        responsibleUserId: current.responsibleUserId, activeIdentityContextId: current.activeIdentityContextId,
        completionContractId: current.completionContractId, completionContractSha256: current.completionContractSha256 });
      await db.update(issues).set({ executionRunId: earlierRunId, checkoutRunId: earlierRunId }).where(eq(issues.id, issueId));
      await new PaperclipRunnerToolAuthority(db, { ...binding, runId: earlierRunId }).execute({ tool: "set_task_monitor", callId: randomUUID(),
        arguments: { idempotencyKey: "earlier", monitor: scenario === "reused check" ? monitor
          : { nextCheckAt: new Date(Date.now() + 60 * 60_000).toISOString(), notes: "Earlier check" } } });
      const earlierJson = {
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" },
        result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Waiting for the earlier check.",
          completionClaim: { contractRevision: native.completionContract.revision, objectiveSatisfied: false, criteria: [],
            remainingWork: [{ description: "Check the result", blocksCompletion: true }] },
          continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey: "earlier" },
          evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      };
      const canonicalSha256 = `sha256:${nativeSha256({ ...earlierJson, turnId: null })}`;
      const serverFingerprint = `sha256:${nativeSha256({ runId: earlierRunId, completionContractSha256: current.completionContractSha256, canonicalSha256 })}`;
      const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId: earlierRunId, completionContractId: current.completionContractId!,
        serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson: earlierJson }).returning();
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: earlierRunId, phase: "workspace_finalizing", resultId: result.id });
      await finalizeNativeRun({ db, runId: earlierRunId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    }
    const personBooked = ["a person's check", "person reopens early", "no recovery"].includes(scenario);
    const response = scenario.startsWith("response_wake") || scenario === "not settled yet, no check", booked = scenario === "reused check" || personBooked;
    if (personBooked) await request(board({ db, companyId, userId })).patch(`/api/issues/${issueId}`).send({ executionPolicy: { monitor } }).expect(200);
    if (!response && scenario !== "no monitor" && !booked) await new PaperclipRunnerToolAuthority(db, binding).execute({
      tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "schedule", monitor },
    });
    const earlierAgain = scenario === "an earlier time set again";
    if (earlierAgain) await new PaperclipRunnerToolAuthority(db, binding).execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: "later", monitor: { ...monitor, nextCheckAt: new Date(Date.now() + 16 * 60_000).toISOString() } } });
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
    await db.update(nativeRunFinalizations).set({ phase: "workspace_finalizing", resultId: result.id }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ nativePhase: "workspace_finalizing" }).where(eq(heartbeatRuns.id, runId));
    // The turn waits for its second time. Then a person sets the first one again.
    if (earlierAgain) await request(board({ db, companyId, userId })).patch(`/api/issues/${issueId}`).send({ executionPolicy: { monitor } }).expect(200);
    if (scenario === "time moved") await request(board({ db, companyId, userId })).patch(`/api/issues/${issueId}`)
      .send({ executionPolicy: { monitor: { ...monitor, nextCheckAt: new Date(Date.parse(monitor.nextCheckAt) + 60_000).toISOString() } } }).expect(200);
    const reopen = scenario === "reopened prerequisite";
    const prerequisiteId = randomUUID();
    const busy = scenario === "prerequisite busy once" || scenario === "prerequisite busy at every try";
    if (scenario === "dependency" || reopen || busy) {
      await db.insert(issues).values({ companyId, id: prerequisiteId, title: "Review prerequisite",
        status: reopen || busy ? "done" : "todo", completedAt: reopen || busy ? new Date() : null });
      await db.insert(issueRelations).values({ companyId, issueId: prerequisiteId, relatedIssueId: issueId, type: "blocks" });
    }
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0];
    const save = async () => {
      const attempt = await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId, liveHeartbeat: true },
        ownership => saveRemoteWorkspace({ db, workspace: prepared.workspace, lease: prepared.lease, target,
          runId, assertOwned: ownership.assertHeld }).catch((error: unknown) => error));
      if (!attempt.acquired) throw new Error(attempt.reason);
      return attempt;
    };
    const settle = () => finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const decisions = () => db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, "monitor_wait_authority_lost"), inArray(issueRecoveryActions.status, ["active", "escalated"])));
    const send = () => request(board({ db, companyId, userId })).post(`/api/issues/${issueId}/comments`).send({ body: "Please go on." }).expect(201);
    const recovered = { send, db, issueId, agentId, userId, companyId, monitor, task, settle, decisions, holds, resultJson, run, manager };
    if (start === "ordinary check") {
      expect((await save()).value).not.toBeInstanceOf(Error);
      if (scenario === "no recovery") {
        // A completed run with neither a booking receipt nor a repaired workspace.
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        await issueService(db).clearCheckoutRunIfTerminal(issueId, companyId);
      }
      await settle();
      await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
      await issueService(db).clearCheckoutRunIfTerminal(issueId, companyId);
      expect(await task()).toMatchObject({ executionRunId: null, checkoutRunId: null });
      const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      return { ...recovered, owner };
    }
    const offline = prepared.remoteRoot + ".offline";
    await rename(prepared.remoteRoot, offline);
    for (let pass = 0; pass < 3; pass++) {
      // Everybody in the company is stopped while the save is still being tried. The answer is already in.
      if (pass === 2 && scenario.endsWith("company stop")) await db.update(heartbeatRuns).set({ status: "cancelled",
        errorCode: "company_emergency_stop", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const attempt = await save();
      expect(attempt.value).toBeInstanceOf(Error);
      await recordNativeFinalizationFailure({ db, runId, error: attempt.value, failureScope: "workspace", projectRunStatus: true });
    }
    await rename(offline, prepared.remoteRoot);
    const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted")));
    expect(action.evidence).toMatchObject({ workspaceFinalizeAttempt: 3, workspaceFinalizationBlock: { runId } });
    expect((await task()).status).toBe("blocked");
    await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
    // Recovery must work with the locks the failed save actually left behind.
    expect(await task()).toMatchObject({ executionRunId: null, checkoutRunId: null });
    if (scenario === "person reopens" || scenario === "person reopens early" || scenario === "person blocks") {
      await issueService(db).update(issueId, { status: "in_progress", actorUserId: userId });
      if (scenario === "person blocks") await issueService(db).update(issueId, { status: "blocked", actorUserId: userId });
    }
    if (scenario === "another agent blocks") await issueService(db).update(issueId, { status: "blocked", actorAgentId: fixture.current.agentId });
    if (scenario === "note without a status change") await db.update(issues).set({ unblockDescriptor: newerBlock }).where(eq(issues.id, issueId));
    if (scenario === "unblock note") await issueService(db).update(issueId, { unblockDescriptor: newerBlock, actorUserId: userId });
    if (scenario === "task paused") await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause", status: "active" });
    if (scenario === "agent paused") await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    if (scenario === "check cleared") await request(board({ db, companyId, userId })).patch(`/api/issues/${issueId}`).send({ executionPolicy: null }).expect(200);
    if (scenario === "wake already requested") await db.update(issues).set({ monitorWakeRequestedAt: new Date() }).where(eq(issues.id, issueId));
    if (scenario === "two prior statuses" || scenario === "two bookings at once") {
      const booking = scenario === "two bookings at once";
      const [event] = await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.runId, runId),
        eq(activityLog.action, booking ? "issue.monitor_scheduled" : "issue.updated")));
      await db.insert(activityLog).values({ ...event, id: randomUUID(), createdAt: sql`(select created_at from activity_log where id = ${event.id})`,
        details: { ...event.details, ...(booking ? { nextCheckAt: new Date().toISOString() } : { fromStatus: "in_review" }) } });
    }
    // The block makes the server judge the earlier result again. That decision is newer than the block, but it is not a new block.
    if (earlierRunId) await reconcileNativeFinalizations(db, [earlierRunId]);
    await recoverRetainedWorkspace({ db, companyId, issueId, runId, actionId: action.id, environmentRuntime: runtime });
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(await verifiedWorkspaceRepairReceipt(db, saved)).toBeTruthy();
    // Recovery may already have applied the result. Either way it must be applied exactly once.
    await resumePreservedResultFinalization(db, companyId, runId);
    const [applied] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(applied.recoveryHistory.filter(entry => entry.kind === "preserved_result_finalization")).toHaveLength(1);
    // After the result is released for settlement, but before it can act on the task.
    if (scenario === "new assignee") await issueService(db).update(issueId, { assigneeAgentId: fixture.current.agentId, actorUserId: userId });
    if (scenario === "closed") await issueService(db).update(issueId, { status: "cancelled", actorUserId: userId });
    if (!start && (scenario === "due" || scenario === "due in progress" || chat || reopen)) {
      // The schedule elapsed during recovery. Advance only the clock, not the receipt or monitor.
      vi.setSystemTime(new Date(Date.parse(monitor.nextCheckAt) + 1));
      onTestFinished(() => { vi.useRealTimers(); });
    }
    const unsettled = scenario.endsWith("no try can settle it");
    if (busy || unsettled) {
      // Somebody else's transaction holds the prerequisite's row, so a try can't prove that it is still done. Or nobody can
      // write a decision at all.
      onTestFinished(() => { vi.useRealTimers(); });
      // As the accepted result leaves its run on a real server.
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"prpRunTerminalState":"succeeded","prpTurnTerminalState":"completed","prpReportedWorkDisposition":"yielded"}'::jsonb` })
        .where(eq(heartbeatRuns.id, runId));
      const server = unsettled ? createDb(temporary.connectionString, { statementTimeoutMs: 500 }) : db;
      await db.transaction(async tx => {
        if (unsettled) await tx.execute(sql`lock table ${statusDecisions} in share mode`);
        else await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, prerequisiteId)).for("update");
        for (let next: Date | null = new Date(), tries = 0; next && tries < (scenario === "prerequisite busy once" ? 1 : 20); tries++) {
          await finalizeNativeRun({ db: server, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true, onlyWhenDue: true });
          [{ next }] = await db.select({ next: nativeRunFinalizations.nextAttemptAt }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
          if (busy) expect.soft((await task()).status, `after try ${tries + 1}`).toBe("blocked");
          if (next) vi.setSystemTime(new Date(next.getTime() + 1));
        }
      });
    }
    if (scenario.startsWith("not settled yet")) return { ...recovered, owner: applied };
    const blockWhileSettling = scenario === "person blocks while it settles";
    if (reopen || blockWhileSettling || scenario === "Stop while settling" || scenario === "pause while settling") {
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
        if (reopen) await issueService(db).update(prerequisiteId, { status: "todo", actorUserId: userId });
        else if (blockWhileSettling) await issueService(db).update(issueId, { status: "blocked", unblockDescriptor: newerBlock, actorUserId: userId });
        else await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} ||
          ${JSON.stringify({ [scenario === "Stop while settling" ? "personStop" : "pauseTurnStop"]: { requestedAt: new Date().toISOString(), userId, afterResult: true } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
        return { settling };
      });
      await settling;
    } else if (scenario === "future") {
      // Two controllers can take up the same result. One can see a busy lease
      // or the other's commit; neither can create a second decision.
      const peer = createDb(temporary.connectionString);
      const attempts = await Promise.allSettled([
        settle(), finalizeNativeRun({ db: peer, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true }),
      ]);
      expect(attempts.some(attempt => attempt.status === "fulfilled")).toBe(true);
      for (const attempt of attempts) {
        if (attempt.status === "rejected") expect(attempt.reason).toMatchObject({ reason: "lease_busy" });
      }
    } else if (scenario !== "prerequisite busy at every try" && !unsettled) await settle();
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { ...recovered, owner };
  }

  function board({ db, companyId, userId }: { db: ReturnType<typeof createDb>; companyId: string; userId: string }) {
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

  async function checkDispatch(f: Awaited<ReturnType<typeof recover>>, expected: boolean, at?: Date, nextCheckAt = f.monitor.nextCheckAt) {
    // Hold capacity until both schedulers have had a chance to enqueue the check.
    const [busy] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" }).returning();
    try {
      const heartbeat = heartbeatService(f.db);
      const ticks = await Promise.all([heartbeat.tickIssueMonitors(at),
        heartbeatService(createDb(fixture.current.temporary.connectionString)).tickIssueMonitors(at)]);
      expect.soft(ticks.reduce((sum, tick) => sum + tick.triggered, 0)).toBe(expected ? 1 : 0);
      expect((await heartbeat.tickIssueMonitors(at)).triggered).toBe(0);
      const wakes = await f.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.reason, "issue_monitor_due"), eq(agentWakeupRequests.idempotencyKey, `issue-monitor:${f.issueId}:${nextCheckAt}`)));
      expect(wakes.map(wake => wake.runId)).toEqual(expected ? [expect.any(String)] : []);
      return wakes[0]?.runId ?? null;
    } finally {
      await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    }
  }

  // The check has rung and its start is on the way. A move among the open statuses doesn't withdraw it.
  it.each(["ordinary check", "recovered check"] as const)("starts a due check once when somebody moves the task to In review while it prepares: %s", async start => {
    const f = await recover("in_progress", "task", start);
    const { db, companyId, issueId, agentId } = f;
    const check = await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
    const starts: string[] = [];
    const worker = heartbeatService(db, {
      pluginWorkerManager: f.manager,
      beforeNativeRuntimeSelection: async runId => { if (runId === check) await request(board(f)).patch(`/api/issues/${issueId}`).send({ status: "in_review" }).expect(200); },
      nativeSessionBackendFactory: ({ binding }) => { starts.push(binding.runId); throw new Error("The test ends where the agent would start"); },
    });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(starts).toEqual([check]);
  }, 60_000);

  it.each([["in_progress", "due in progress"], ["in_review", "due"],
    ["in_progress", "future"], ["in_review", "person reopens"]] as const)(
    "settles the preserved %s schedule once: %s", async (status, scenario) => {
      const f = await recover(status, scenario);
      expect.soft(f.owner).toMatchObject({ phase: "committed", failureCode: null });
      const expectedStatus = scenario === "person reopens" ? "in_progress" : status;
      const page = await request(board(f)).get(`/api/issues/${f.issueId}?view=core`).expect(200);
      expect.soft(page.body.status).toBe(expectedStatus);
      expect.soft(await f.task()).toMatchObject({ status: expectedStatus,
        monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
      expect.soft(await f.holds()).toHaveLength(0);
      const decisions = await f.decisions();
      expect.soft(decisions).toMatchObject([{ reasonCode: "scheduled_monitor_preserved" }]);
      await f.settle();
      expect(await f.decisions()).toEqual(decisions);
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
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "workspace_finalizing", resultId: result.id });
        await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
        const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        expect(next.status).toBe("succeeded");
        await f.settle();
        expect(await f.decisions()).toEqual(decisions);
        expect(await f.holds()).toHaveLength(0);
      } else {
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

  // A chat waits for its person after each answer, so its check doesn't ring there. This repair leaves it as it was.
  it("restores the check when a prerequisite was only busy for one try", async () => {
    const f = await recover("in_progress", "prerequisite busy once");
    expect(f.owner).toMatchObject({ phase: "committed", failureCode: null });
    expect(await f.task()).toMatchObject({ status: "in_progress" });
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it("keeps the task blocked when no try could prove its prerequisite, and Retry brings the check back", async () => {
    const f = await recover("in_progress", "prerequisite busy at every try");
    const { db, issueId, run } = f, booked = { monitorNextCheckAt: new Date(f.monitor.nextCheckAt) };
    expect(f.owner).toMatchObject({ phase: "terminal_failure", failureCode: "native_finalization_retry_exhausted" });
    expect(await f.task()).toMatchObject({ status: "blocked", ...booked });
    expect(await f.decisions()).toHaveLength(0);
    // The person's Retry on the task settles the same saved result, by itself. No new turn starts for it.
    await request(board(f)).post(`/api/issues/${issueId}/retry`).send({ observedRunId: run.id, idempotencyKey: randomUUID() }).expect(202);
    await expect.poll(async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, issueId))).map(row => row.phase),
      { timeout: 20_000 }).toEqual(["committed"]);
    expect(await f.decisions()).toMatchObject([{ reasonCode: "scheduled_monitor_preserved" }]);
    expect(await f.task()).toMatchObject({ status: "in_progress", ...booked });
    expect(await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, "native_finalization_retry_exhausted"), inArray(issueRecoveryActions.status, ["active", "escalated"])))).toHaveLength(0);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, issueId))).toHaveLength(1);
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  // Neither gets a check back. When every try failed, they still go to In review with a notice, as without this repair.
  it.each(["chat", "response_wake"])("moves to In review when no try could settle it and no check comes back: %s", async kind => {
    const f = await recover("in_progress", `${kind}, no try can settle it`);
    expect(f.owner).toMatchObject({ phase: "terminal_failure", failureCode: "native_finalization_retry_exhausted" });
    const page = await request(board(f)).get(`/api/issues/${f.issueId}?view=core`).expect(200);
    expect(page.body.status).toBe("in_review");
    expect(await f.decisions()).toHaveLength(0);
    expect(await f.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.cause, "native_finalization_retry_exhausted"), eq(issueRecoveryActions.status, "active")))).toHaveLength(1);
  }, 60_000);

  it("keeps the block of a booked check after a stop of the whole company", async () => {
    const f = await recover("in_progress", "company stop");
    expect((await f.decisions()).some(decision => decision.reasonCode === "scheduled_monitor_preserved")).toBe(false);
    expect(await f.task()).toMatchObject({ status: "blocked", monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    await checkDispatch(f, false, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it("still settles an answer that waits for a message after a stop of the whole company", async () => {
    const f = await recover("in_progress", "response_wake, company stop");
    expect(f.owner.phase).toBe("committed");
    expect(await f.task()).toMatchObject({ status: "in_progress", monitorNextCheckAt: null });
  }, 60_000);

  it("leaves a chat blocked after its files are recovered", async () => {
    const f = await recover("in_progress", "chat");
    expect(await f.task()).toMatchObject({ status: "blocked", monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    expect(f.owner.failureCode).toBe("monitor_wait_authority_lost");
    const [notice] = await f.holds();
    await issueService(f.db).update(f.issueId, { status: "in_progress", actorUserId: f.userId });
    await f.settle();
    expect(await f.holds()).toEqual([notice]);
    expect((await f.decisions()).filter(decision => decision.reasonCode === "scheduled_monitor_preserved")).toEqual([]);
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
    const [notice] = await f.holds();
    expect(notice.evidence.runId).toBe(f.run.id);
    await issueService(f.db).update(f.issueId, { status: "in_progress", actorUserId: f.userId });
    await f.settle();
    const settled = await f.decisions();
    expect(settled.filter(d => d.reasonCode === "scheduled_monitor_preserved")).toHaveLength(1);
    await f.settle();
    expect(await f.decisions()).toEqual(settled);
    expect(await f.holds()).toHaveLength(0);
    // Restart with that notice still outstanding, as after a crash between commit and cleanup.
    await f.db.update(issueRecoveryActions).set({ status: "active", resolvedAt: null, outcome: null, resolutionNote: null })
      .where(eq(issueRecoveryActions.id, notice.id));
    const worker = nativeRecoveryNoticeWork(f.db);
    const entries = await worker.load({ companyId: f.companyId, issueId: f.issueId });
    expect(entries.map(e => e.id)).toEqual([f.run.id]);
    await worker.check(entries[0]);
    expect(await f.holds()).toHaveLength(0);
  }, 60_000);

  it("leaves an unrelated notice open even when it names the same failed decision", async () => {
    const f = await recover("in_progress", "person blocks");
    const [notice] = await f.holds();
    await issueService(f.db).update(f.issueId, { status: "in_progress", actorUserId: f.userId });
    await f.settle();
    expect(await f.holds()).toHaveLength(0);
    const [other] = await f.db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: notice.kind, ownerAgentId: f.agentId, cause: notice.cause, evidence: notice.evidence,
      fingerprint: randomUUID(), nextAction: "Check the other wait" }).returning();
    await f.settle();
    expect(await f.holds()).toEqual([other]);
  }, 60_000);

  it("restores the check although an earlier run was judged again after the block", async () => {
    const f = await recover("in_progress", "earlier run");
    const decisions = await f.db.select({ runId: statusDecisions.runId, from: statusDecisions.fromStatus, to: statusDecisions.toStatus, reason: statusDecisions.reasonCode })
      .from(statusDecisions).where(eq(statusDecisions.issueId, f.issueId)).orderBy(statusDecisions.createdAt);
    expect(decisions.map(({ runId, ...decision }) => ({ ...decision, earlier: runId !== f.run.id }))).toEqual([
      { from: "in_progress", to: "in_progress", reason: "scheduled_monitor_waiting", earlier: true },
      { from: "blocked", to: "blocked", reason: "prior_status_terminal_preserved", earlier: true },
      { from: "blocked", to: "in_progress", reason: "scheduled_monitor_preserved", earlier: false },
    ]);
    expect(await f.task()).toMatchObject({ status: "in_progress", monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    expect(await f.holds()).toHaveLength(0);
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  // A message can wake a turn that books no check itself. It ends on the check that was booked before it.
  it.each(["an earlier turn", "a person"].flatMap(booker => ["saved the first time", "recovered", "recovered, and a person reopens the task"].map(files => [booker, files])))(
    "keeps a check that %s booked before the turn: files %s", async (booker, files) => {
    const f = await recover("in_progress", booker === "a person" ? "a person's check" : "reused check", files === "saved the first time" ? "ordinary check" : undefined);
    if (files === "recovered, and a person reopens the task") {
      await issueService(f.db).update(f.issueId, { status: "in_progress", actorUserId: f.userId });
      await f.settle();
    }
    const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.run.id));
    expect(owner).toMatchObject({ phase: "committed", failureCode: null });
    expect(await f.task()).toMatchObject({ status: "in_progress", monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    expect(await f.holds()).toHaveLength(0);
  }, 60_000);

  // The agent's closing words wait with the result. They appear once, whether its files were saved at once or recovered.
  it.each([["in_progress", "future", "ordinary check"], ["in_progress", "future", undefined], ["in_progress", "due in progress", undefined],
    ["in_review", "due", undefined], ["in_progress", "reused check", undefined]] as const)(
    "shows the agent's closing comment once: %s, %s, %s", async (status, scenario, start) => {
      const f = await recover(status, scenario, start);
      const work = nativeResponsePresentationWork(f.db), scope = { companyId: f.companyId, issueId: f.issueId, runId: f.run.id };
      const closing = async () => ((await request(board(f)).get(`/api/issues/${f.issueId}/comments`).expect(200)).body as { body: string }[])
        .filter(comment => comment.body.includes(f.resultJson.result.summary));
      for (const entry of await work.load(scope)) await work.check(entry);
      expect(await closing()).toHaveLength(1);
      // Another look at the same result, and another settlement, add no second one.
      await f.settle();
      for (const entry of await work.load(scope)) await work.check(entry);
      expect(await closing()).toHaveLength(1);
    }, 60_000);

  it("keeps a person's earlier booking if they reopen before the result settles", async () => {
    const f = await recover("in_review", "person reopens early");
    expect(f.owner.phase).toBe("committed");
    expect(await f.task()).toMatchObject({ status: "in_progress", monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it("does not use somebody else's booking to settle an ordinary run after release", async () => {
    const f = await recover("in_progress", "no recovery", "ordinary check");
    expect(f.owner.failureCode).toBe("monitor_wait_authority_lost");
  }, 60_000);

  it("keeps a person's block that lands while the recovered result settles", async () => {
    const f = await recover("in_progress", "person blocks while it settles");
    expect(await f.task()).toMatchObject({ status: "blocked", unblockDescriptor: newerBlock });
    expect(f.owner.failureCode).toBe("monitor_wait_authority_lost");
    await checkDispatch(f, false, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it.each(["another agent blocks", "unblock note", "note without a status change", "new assignee", "closed", "task paused", "agent paused", "pause while settling",
    "Stop while settling", "time moved", "check cleared", "wake already requested", "two prior statuses", "two bookings at once"])(
    "leaves the task alone after recovery: %s", async scenario => {
      const f = await recover("in_progress", scenario);
      const task = await f.task();
      expect(task.status).toBe(scenario === "closed" ? "cancelled" : "blocked");
      if (scenario === "unblock note") expect(task.unblockDescriptor).toEqual(newerBlock);
      if (scenario === "new assignee") expect(task.assigneeAgentId).toBe(fixture.current.agentId);
      if (scenario === "time moved") expect(task.monitorNextCheckAt).toEqual(new Date(Date.parse(f.monitor.nextCheckAt) + 60_000));
      if (scenario === "check cleared") expect(task.monitorNextCheckAt).toBeNull();
      expect((await f.decisions()).some(d => d.reasonCode === "scheduled_monitor_preserved")).toBe(false);
    }, 60_000);

  it.each(["person blocks", "different schedule", "an earlier time set again", "no monitor"])("does not lift an unowned or unscheduled block: %s", async scenario => {
    const f = await recover("in_progress", scenario);
    expect((await f.task()).status).toBe("blocked");
    expect(f.owner).toMatchObject({ phase: "retryable_failure", failureCode: "monitor_wait_authority_lost" });
  }, 60_000);

  type Recovered = Awaited<ReturnType<typeof recover>>;
  /** The server's own look for open tasks without a run. */
  async function lookForStranded(f: Recovered, afterStrandedLatestRunRead?: (read: { runId: string | null }) => Promise<void>) {
    let again: number | undefined;
    await recoveryService(f.db, { enqueueWakeup: heartbeatService(f.db).wakeup, afterStrandedLatestRunRead })
      .reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, onDeferredDeadline: at => { again = at; } });
    return again;
  }
  const turnsAfter = async (f: Recovered) => (await f.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`))).filter(run => run.id !== f.run.id).map(run => run.contextSnapshot?.wakeReason);
  async function settledAs(f: Recovered) {
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.run.id));
    return [owner.phase, run.status];
  }
  /** The agent's one place is taken, so a turn that somebody starts stays in the queue. */
  async function placeTaken(f: Recovered) {
    const [busy] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" }).returning();
    return () => f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
  }
  /** The result is committed and the task is open again. A lock stops the finalizer just before it sets the run from failed to
   * succeeded. The look reads the run there, and goes on when the finalizer has ended. */
  async function lookWhileItSettles(f: Recovered) {
    let ended!: () => void, look!: Promise<number | undefined>;
    const finalizerEnded = new Promise<void>(resolve => { ended = resolve; });
    const { settling } = await f.db.transaction(async tx => {
      await tx.execute(sql`select id from heartbeat_runs where id = ${f.run.id} for key share`);
      const settling = f.settle();
      await expect.poll(() => settledAs(f), { timeout: 20_000 }).toEqual(["committed", "failed"]);
      await new Promise<void>((hasRead, failed) => {
        look = lookForStranded(f, async ({ runId }) => { expect(runId).toBe(f.run.id); hasRead(); await finalizerEnded; });
        look.then(() => failed(new Error("the look ended without reading the run")), failed);
      });
      return { settling };
    });
    await settling;
    expect(await settledAs(f)).toEqual(["committed", "succeeded"]);
    ended();
    return look;
  }
  /** The server that settles the result is killed in the same moment. */
  async function killedWhileItSettles(f: Recovered) {
    const died = await promisify(execFile)(process.execPath, ["--import", "tsx", "--input-type=module", "-e", `
      import { createDb } from "@paperclipai/db";
      import { finalizeNativeRun } from "./src/services/native-runtime/native-run-finalizer.ts";
      await finalizeNativeRun({ db: createDb(process.env.DATABASE_URL), runId: process.argv[1], workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    `, f.run.id], { cwd: join(import.meta.dirname, "../.."), timeout: 90_000,
      env: { ...process.env, PAPERCLIP_CRASH_POINT: "native.finalize.after_decision_before_projection" } }).then(() => null, (error: { signal: string }) => error.signal);
    expect(died).toBe("SIGKILL");
    expect(await settledAs(f)).toEqual(["committed", "failed"]);
  }

  it.each(["in_progress", "in_review"] as const)("starts no turn before the booked check when the server looks while the result settles: %s", async status => {
    const f = await recover(status, "not settled yet"), free = await placeTaken(f);
    await lookWhileItSettles(f);
    expect(await turnsAfter(f)).toEqual([]);
    await lookForStranded(f);
    expect(await turnsAfter(f)).toEqual([]);
    await free();
    expect(await f.task()).toMatchObject({ status, monitorNextCheckAt: new Date(f.monitor.nextCheckAt) });
    await checkDispatch(f, false);
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it("fires the booked check when the server stopped while the result settled", async () => {
    const f = await recover("in_progress", "not settled yet"), free = await placeTaken(f);
    await killedWhileItSettles(f);
    await lookForStranded(f);
    expect(await turnsAfter(f)).toEqual([]);
    await free();
    await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it.each(["the turn waits for a reply", "the hour of the check has passed"])("looks again at the settled result, and the task does not get stuck: %s", async what => {
    const reply = what === "the turn waits for a reply";
    const f = await recover("in_progress", reply ? "not settled yet, no check" : "not settled yet"), free = await placeTaken(f);
    if (!reply) {
      vi.setSystemTime(new Date(Date.parse(f.monitor.nextCheckAt) + 1));
      onTestFinished(() => { vi.useRealTimers(); });
    }
    expect(await lookWhileItSettles(f), "the next look is asked for at once").toBeLessThanOrEqual(Date.now());
    await lookForStranded(f);
    expect(await turnsAfter(f)).toEqual([]);
    if (reply) await f.send(); else await heartbeatService(f.db).tickIssueMonitors();
    await expect.poll(() => turnsAfter(f), { timeout: 15_000 }).toEqual([reply ? "issue_commented" : "issue_monitor_due"]);
    await free();
  }, 60_000);

  it("leaves a run that stays failed to the recovery as before", async () => {
    const f = await recover("in_progress", "not settled yet"), free = await placeTaken(f);
    await issueService(f.db).update(f.issueId, { status: "in_progress", actorUserId: f.userId });
    const before = await settledAs(f);
    await lookForStranded(f);
    expect(await settledAs(f)).toEqual(before);
    expect([(await f.task()).status, await turnsAfter(f)]).toEqual(["in_progress", []]);
    await free();
  }, 60_000);
});
