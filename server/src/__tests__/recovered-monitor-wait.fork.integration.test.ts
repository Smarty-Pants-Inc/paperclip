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
import { afterAll, beforeAll, expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, environmentLeases, environments, heartbeatRuns, issueRecoveryActions,
  issueComments, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations, nativeRunResults, plugins, statusDecisions, workAssessments, workspaceOperations } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { settleConversationTurnForRun } from "../services/agent-conversations.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "../services/issue-monitors.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { withNativeWorkspaceFinalizationOwnership } from "../services/native-runtime/native-workspace-finalization-ownership.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { resumePreservedResultFinalization } from "../services/preserved-result-finalization.js";
import { reconcileNativeFinalizations } from "../services/native-runtime/native-finalization-reconciler.js";
import { finalizeNativeRun, recordNativeFinalizationFailure, recoverCommittedNativeChatResponse } from "../services/native-runtime/native-run-finalizer.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../services/remote-workspaces.js";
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
    const chat = scenario === "chat" || scenario === "chat after reconciliation";
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    // A case that starts its check gets an agent, and so a queue, of its own.
    const agentId = start ? randomUUID() : fixture.current.agentId;
    if (start) await db.insert(agents).values({ id: agentId, companyId, name: `Check ${agentId}`, role: "engineer", status: "active",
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
    // A turn of the same task before this one. It also ended with a check, and its result is already settled.
    const earlierRunId = scenario === "earlier run" ? randomUUID() : null;
    if (earlierRunId) {
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running",
        contextSnapshot: { issueId }, createdAt: new Date(Date.now() - 30 * 60_000), startedAt: new Date(Date.now() - 29 * 60_000),
        responsibleUserId: current.responsibleUserId, activeIdentityContextId: current.activeIdentityContextId,
        completionContractId: current.completionContractId, completionContractSha256: current.completionContractSha256 });
      await db.update(issues).set({ executionRunId: earlierRunId, checkoutRunId: earlierRunId }).where(eq(issues.id, issueId));
      await new PaperclipRunnerToolAuthority(db, { ...binding, runId: earlierRunId }).execute({ tool: "set_task_monitor", callId: randomUUID(),
        arguments: { idempotencyKey: "earlier", monitor: { nextCheckAt: new Date(Date.now() + 60 * 60_000).toISOString(), notes: "Earlier check" } } });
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
    await db.update(nativeRunFinalizations).set({ phase: "workspace_finalizing", resultId: result.id }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ nativePhase: "workspace_finalizing" }).where(eq(heartbeatRuns.id, runId));
    const reopen = scenario === "reopened prerequisite";
    const prerequisiteId = randomUUID();
    if (scenario === "dependency" || reopen) {
      await db.insert(issues).values({ companyId, id: prerequisiteId, title: "Review prerequisite",
        status: reopen ? "done" : "todo", completedAt: reopen ? new Date() : null });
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
    const recovered = { db, issueId, agentId, userId, companyId, monitor, task, settle, decisions, holds, resultJson, run, manager };
    if (start === "ordinary check") {
      expect((await save()).value).not.toBeInstanceOf(Error);
      await settle();
      await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      return { ...recovered, owner };
    }
    const offline = prepared.remoteRoot + ".offline";
    await rename(prepared.remoteRoot, offline);
    for (let pass = 0; pass < 3; pass++) {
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
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    if (scenario === "person reopens" || scenario === "person blocks") {
      await issueService(db).update(issueId, { status: "in_progress", actorUserId: userId });
      if (scenario === "person blocks") await issueService(db).update(issueId, { status: "blocked", actorUserId: userId });
    }
    // The block makes the server judge the earlier result again. That decision is newer than the block, but it is not a new block.
    if (earlierRunId) await reconcileNativeFinalizations(db, [earlierRunId]);
    await recoverRetainedWorkspace({ db, companyId, issueId, runId, actionId: action.id, environmentRuntime: runtime });
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(await verifiedWorkspaceRepairReceipt(db, saved)).toBeTruthy();
    expect(await resumePreservedResultFinalization(db, companyId, runId)).toBe(true);
    if (!start && (scenario === "due" || chat || reopen)) {
      // The schedule elapsed during recovery. Advance only the clock, not the receipt or monitor.
      vi.setSystemTime(new Date(Date.parse(monitor.nextCheckAt) + 1));
      onTestFinished(() => { vi.useRealTimers(); });
    }
    const blockWhileSettling = scenario === "person blocks while it settles";
    if (reopen || blockWhileSettling) {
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
        else await issueService(db).update(issueId, { status: "blocked", unblockDescriptor: newerBlock, actorUserId: userId });
        return { settling };
      });
      await settling;
    } else await settle();
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { ...recovered, owner };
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
      return wakes[0]?.runId ?? null;
    } finally {
      await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    }
  }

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
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "workspace_finalizing", resultId: result.id });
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

  it.each([
    ["task", "while it is queued", "ordinary check"], ["task", "during its claim", "ordinary check"],
    ["task", "before checkout", "ordinary check"], ["task", "before the hand-off", "ordinary check"],
    ["review", "before the hand-off", "ordinary check"], ["chat", "before checkout", "ordinary check"],
    ["chat", "before the hand-off", "ordinary check"], ["task", "before the hand-off", "recovered check"],
    ["chat", "before checkout", "recovered check"], ["task", "never", "ordinary check"], ["review", "never", "ordinary check"], ["chat", "never", "recovered check"],
  ] as const)("a due check on a %s that a person blocks %s: %s", async (kind, when, start) => {
    const f = await recover(kind === "review" ? "in_review" : "in_progress", kind, start);
    const { db, companyId, issueId, agentId } = f;
    const checkRunId = (await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1)))!;
    let blocked = false;
    const block = async () => {
      if (blocked) return;
      blocked = true;
      await request(board(f)).patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: newerBlock }).expect(200);
    };
    if (when === "while it is queued") await block();
    const starts: string[] = [];
    const worker = heartbeatService(db, {
      pluginWorkerManager: f.manager,
      beforeChatControlRecoveryCheck: async ({ stage }) => { if (when === "during its claim" && stage === "claim") await block(); },
      beforeRunAttempt: async () => { if (when === "before checkout") await block(); },
      beforeNativeRuntimeSelection: async () => { if (when === "before the hand-off") await block(); },
      nativeSessionBackendFactory: ({ binding }) => { starts.push(binding.runId); throw new Error("The test ends where the agent would start"); },
    });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, checkRunId));
    if (when === "never") {
      expect(starts).toEqual([checkRunId]);
      return;
    }
    expect.soft(blocked).toBe(true);
    expect.soft(starts).toEqual([]);
    expect.soft(run.status).toBe("cancelled");
    expect.soft(await f.task()).toMatchObject({ status: "blocked", unblockDescriptor: newerBlock });
    expect(await db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"])))).toEqual([]);
    // An open row of the cancelled check would hold back every later check of the task.
    expect(await db.select({ phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, checkRunId),
      eq(nativeRunFinalizations.phase, "observed")))).toEqual([]);
  }, 60_000);

  it.each(["before checkout", "at hand-off", "recovered", "status change", "close", "reassign", "reschedule", "new time first",
    "new time second", "new time alone", "Stop"])(
    "honours a board update during a claimed check: %s", async change => {
    const f = await recover(change === "status change" ? "in_progress" : "in_review", "review",
      change === "recovered" ? "recovered check" : "ordinary check");
    const { db, companyId, issueId, agentId } = f;
    const at = new Date(Date.parse(f.monitor.nextCheckAt) + 1);
    const check = await checkDispatch(f, true, at);
    const starts: string[] = [];
    const replacement = new Date(at.getTime() + 60_000);
    let patched = false;
    const patch = async () => {
      if (patched) return;
      const executionPolicy = { monitor: { nextCheckAt: replacement.toISOString() } };
      if (change === "new time first") await request(board(f)).patch(`/api/issues/${issueId}`).send({ executionPolicy }).expect(200);
      const fields = change === "close" ? { status: "cancelled" }
        : change === "reassign" ? { status: "in_review", assigneeAgentId: null, assigneeUserId: f.userId }
        : change === "reschedule" ? { status: "in_review", executionPolicy }
        : change === "new time alone" ? { executionPolicy }
        : { status: "in_review" };
      await request(board(f)).patch(`/api/issues/${issueId}`).send(fields).expect(200);
      if (change === "new time second") await request(board(f)).patch(`/api/issues/${issueId}`).send({ executionPolicy }).expect(200);
      if (change === "Stop") await heartbeatService(db).cancelRun(check!, "Stop", {
        suppressImmediateRecovery: true, resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId },
      });
      patched = true;
    };
    const worker = heartbeatService(db, {
      pluginWorkerManager: f.manager,
      beforeRunAttempt: async () => { if (change === "before checkout") await patch(); },
      beforeNativeRuntimeSelection: async runId => { if (runId === check && change !== "before checkout") await patch(); },
      nativeSessionBackendFactory: ({ binding }) => { starts.push(binding.runId); throw new Error("The test ends where the agent would start"); },
    });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(patched).toBe(true);
    await worker.tickIssueMonitors(at);
    await worker.tickIssueMonitors(at);
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, check!));
    const repeated = ["before checkout", "at hand-off", "recovered"].includes(change);
    expect(starts, run.errorCode ?? "").toEqual(repeated ? [check] : []);
    if (!repeated) expect(run.status).toBe("cancelled");
    const task = await f.task();
    const newTime = change === "reschedule" || change.startsWith("new time");
    expect(task.monitorNextCheckAt).toEqual(newTime ? replacement : null);
    if (repeated) expect(task.monitorAttemptCount).toBe(1);
    if (!newTime) return;
    // This fixture made its workspace without the configuration record that a task's first run stores. Its check
    // therefore logged "configuration changed", which a later run of an unchanged task does not log.
    await db.delete(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, check!), eq(workspaceOperations.phase, "workspace_config_freshness")));
    // Only the check for the new time starts, and it starts once.
    for (let pass = 0; pass < 2; pass++) {
      await worker.tickIssueMonitors(new Date(replacement.getTime() + 1));
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    }
    const [next] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `issue-monitor:${issueId}:${replacement.toISOString()}`));
    expect(starts).toEqual([next.runId]);
  }, 60_000);

  it.each(["a retry", "the same run again"])("a check that booked its next time and then crashed goes on: %s", async again => {
    const f = await recover("in_review", "review", "ordinary check");
    const { db, companyId, issueId, agentId } = f;
    const at = new Date(Date.parse(f.monitor.nextCheckAt) + 1);
    const check = (await checkDispatch(f, true, at))!;
    const booked = new Date(at.getTime() + 60_000);
    await db.transaction(async tx => {
      const [task] = await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      const { monitor } = setTaskMonitorSchema.parse({ idempotencyKey: "next", monitor: { nextCheckAt: booked.toISOString(), notes: "Next check" } });
      await tx.update(issues).set(prepareIssueMonitorUpdate(task, monitor, { type: "agent", agentId })).where(eq(issues.id, issueId));
    });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, check));
    let expected = check;
    if (again === "a retry") {
      expected = randomUUID();
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, check));
      const contextSnapshot = { ...source.contextSnapshot, retryOfRunId: check };
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_monitor_due",
        status: "queued", requestedByActorType: "system", payload: { issueId } }).returning();
      await db.insert(heartbeatRuns).values({ id: expected, companyId, agentId, issueId, status: "queued", invocationSource: "automation",
        wakeupRequestId: wake.id, retryOfRunId: check, responsibleUserId: source.responsibleUserId, contextSnapshot });
      await db.update(agentWakeupRequests).set({ runId: expected }).where(eq(agentWakeupRequests.id, wake.id));
      await db.update(issues).set({ executionRunId: expected }).where(eq(issues.id, issueId));
    } else await db.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, check));
    const starts: string[] = [];
    const worker = heartbeatService(db, { pluginWorkerManager: f.manager,
      nativeSessionBackendFactory: ({ binding }) => { starts.push(binding.runId); throw new Error("The test ends where the agent would start"); } });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(starts).toEqual([expected]);
    expect((await f.task()).monitorNextCheckAt).toEqual(booked);
  }, 60_000);

  it("tells the owner of a blocked chat about an open question, and keeps the block", async () => {
    const f = await recover("in_progress", "chat", "ordinary check");
    const { db, companyId, issueId, agentId } = f;
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: f.run.id, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "pending", title: "Which window?", addresseeUserId: f.userId,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which window?", options: [], selectionMode: "single", required: true, allowOther: true }] } }).returning();
    await request(board(f)).patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: newerBlock }).expect(200);
    const blocked = await f.task();
    for (let pass = 0; pass < 2; pass++) await settleConversationTurnForRun(db, companyId, f.run.id, { cardWaitNotice: true });
    expect(await f.task()).toMatchObject({ status: "blocked", statusVersion: blocked.statusVersion, unblockDescriptor: newerBlock });
    const notices = await db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system")));
    expect(notices.filter(notice => notice.body.includes(card.id))).toHaveLength(1);
  }, 60_000);

  it("still releases a non-monitor execution on a repeated review status", async () => {
    const f = await recover("in_review", "review", "ordinary check");
    const [run] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      status: "running", contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned" } }).returning();
    await f.db.update(issues).set({ executionRunId: run.id, checkoutRunId: run.id }).where(eq(issues.id, f.issueId));
    await request(board(f)).patch(`/api/issues/${f.issueId}`).send({ status: "in_review" }).expect(200);
    expect(await f.task()).toMatchObject({ executionRunId: null, checkoutRunId: null });
  }, 60_000);

  it("keeps a board block between the recovered chat reply and settlement", async () => {
    const f = await recover("in_progress", "chat");
    await recoverCommittedNativeChatResponse(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.run.id });
    await request(board(f)).patch(`/api/issues/${f.issueId}`).send({ status: "blocked", unblockDescriptor: newerBlock }).expect(200);
    const blocked = await f.task();
    expect(blocked.status).toBe("blocked");
    await settleConversationTurnForRun(f.db, f.companyId, f.run.id);
    expect(await f.task()).toMatchObject({ status: "blocked", statusVersion: blocked.statusVersion, unblockDescriptor: newerBlock });
    await checkDispatch(f, false);
  }, 60_000);

  it("keeps a person's message that joined a queued check, although the task was blocked in between", async () => {
    const f = await recover("in_progress", "task", "ordinary check");
    const { db, companyId, issueId, agentId } = f;
    const checkRunId = await checkDispatch(f, true, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" }).returning();
    await request(board(f)).patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: newerBlock }).expect(200);
    await request(board(f)).post(`/api/issues/${issueId}/comments`).send({ body: "Please go on now." }).expect(201);
    // The route answers before the message's own wake joins the queued check.
    await expect.poll(async () => (await db.select({ joined: sql<boolean>`${heartbeatRuns.contextSnapshot} ? 'wakeCommentIds'` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, checkRunId!)))[0].joined, { timeout: 10_000 }).toBe(true);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    const starts: string[] = [];
    const worker = heartbeatService(db, { pluginWorkerManager: f.manager,
      nativeSessionBackendFactory: ({ binding }) => { starts.push(binding.runId); throw new Error("The test ends where the agent would start"); } });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(starts).toEqual([checkRunId]);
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

  it("keeps a person's block that lands while the recovered result settles", async () => {
    const f = await recover("in_progress", "person blocks while it settles");
    expect(await f.task()).toMatchObject({ status: "blocked", unblockDescriptor: newerBlock });
    expect(f.owner.failureCode).toBe("monitor_wait_authority_lost");
    await checkDispatch(f, false, new Date(Date.parse(f.monitor.nextCheckAt) + 1));
  }, 60_000);

  it.each(["person blocks", "different schedule", "no monitor"])("does not lift an unowned or unscheduled block: %s", async scenario => {
    const f = await recover("in_progress", scenario);
    expect((await f.task()).status).toBe("blocked");
    expect(f.owner).toMatchObject({ phase: "retryable_failure", failureCode: "monitor_wait_authority_lost" });
  }, 60_000);
});
