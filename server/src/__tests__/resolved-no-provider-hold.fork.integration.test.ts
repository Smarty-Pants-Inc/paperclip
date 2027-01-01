// Fork suite. A native run that failed before any provider work (a lost download,
// no accepted turn, no provider event, no result) leaves a resolved no-replay
// hold. Once its saved-work recovery completes, its saved messages and its last
// blocker's end must start it again once without Retry, keeping a verified
// conversation unless the interrupted wake requested a reset;
// and a bounded indexed pass must settle rows already in that shape. Provider
// work in the run keeps the hold for Retry. No mocks; real failure writer, hold
// settlement, recovery sweep and wake queue on embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb,
  environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations,
  issues, nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments, workspaceOperations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlan } from "./helpers/query-plan.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import {
  heldExecutionsAwaitingFreshContinuation, freshContinuationKeepsSession, resetBacklogContinuationPacingForTests,
} from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { piConversationFixture } from "./helpers/pi-crash-continuation.fork.js";
import { mkdtemp, readFile, rmdir } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import request from "supertest";
import { createApp } from "../app.js";
import { agentService } from "../services/agents.js";
import { boardAuthService } from "../services/board-auth.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";

describe("a resolved no-replay hold behind a run that never reached the agent (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let app: Awaited<ReturnType<typeof createApp>>;
  let storage: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("resolved-no-provider-hold-");
    db = createDb(temporary.connectionString, { maxConnections: 6, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    closeProcessRunAdmission();
    storage = await mkdtemp(join(tmpdir(), "resolved-hold-"));
    app = await createApp(db, {
      uiMode: "none", serverPort: 0, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "local_trusted", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(storage)),
      decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) },
    });
    await app.locals.bundledPluginsStartup;
  }, 90_000);
  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate companies cascade`);
    // This client outlives its companies; the next case has its own sweep quota.
    resetBacklogContinuationPacingForTests(db);
  });
  afterAll(async () => {
    await app?.locals.paperclipShutdown?.();
    if (storage) await rmdir(storage);
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  type SeedOptions = { providerWork?: "accepted" | "event" | "result"; mode?: "plain" | "person" | "reblock";
    old?: boolean; fresh?: boolean; unsaved?: boolean; setupStart?: Date; duringSave?: () => Promise<void> };
  type Conversation = Awaited<ReturnType<ReturnType<typeof piConversationFixture>>>;

  async function taskWithoutRunner(options: SeedOptions) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const userId = "local-board";
    const sessionId = options.unsaved ? null : randomUUID(), finishedAt = new Date(Date.now() - (options.old ? 3 * 86400_000 : 60_000));
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "No provider work", issuePrefix: `NPW${companyId.slice(0, 5)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });

    await db.insert(issues).values({ id: issueId, companyId, title: "Finish the download task", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: userId });
    const [prior] = await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId, agentId, issueId, nativeIssueId: issueId,
      status: "succeeded", runtimeMode: "native", invocationSource: "assignment", triggerDetail: "system",
      responsibleUserId: userId, sessionIdAfter: sessionId, contextSnapshot: { issueId },
      createdAt: new Date(finishedAt.getTime() - 300_000), startedAt: new Date(finishedAt.getTime() - 299_000),
      finishedAt: new Date(finishedAt.getTime() - 240_000) }).returning();
    if (sessionId) await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId }, sessionDisplayId: sessionId, lastRunId: prior!.id });
    return { db, companyId, agentId, issueId, userId, prior: prior!, sessionId, finishedAt };
  }

  async function seed(options: SeedOptions = {}, writer?: Conversation) {
    const { db, companyId, agentId, issueId, userId, prior, sessionId, finishedAt } = writer
      ? { ...writer, userId: writer.owner, prior: writer.first, sessionId: writer.first.nativeSessionId, finishedAt: new Date() }
      : await taskWithoutRunner(options);
    const runId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const startedAt = options.setupStart ?? (writer ? finishedAt : new Date(finishedAt.getTime() - 60_000));
    const assignment = !writer;
    const senderId = randomUUID();
    await db.insert(agents).values({ id: senderId, companyId, name: "Reader", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi" }, runtimeConfig: {}, permissions: {} });
    const [blocker] = await db.insert(issues).values({ companyId, title: "Upstream data export", status: "in_progress",
      priority: "medium" }).returning();
    if (!options.mode || options.mode === "reblock") await db.insert(issueRelations).values({ companyId, issueId: blocker!.id, relatedIssueId: issueId, type: "blocks" });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "failed", runtimeMode: "native", nativePhase: "terminal_failure", invocationSource: assignment ? "assignment" : "automation",
      ...(!assignment && writer ? { nativeSessionId: sessionId, runnerInstanceId: randomUUID(), driverKind: prior.driverKind } : {}),
      triggerDetail: "system", responsibleUserId: userId, errorCode: "native_failed_before_provider_turn",
      error: "The computer could not be set up before the agent started.", sessionIdBefore: sessionId,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: assignment ? "issue_assigned" : "issue_monitor_due",
        ...(options.fresh ? { forceFreshSession: true } : {}) }, createdAt: startedAt, startedAt, finishedAt,
      resultJson: { failureCause: "native_failed_before_provider_turn",
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      runnerProfileJson: { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared",
        descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(),
        leaseId, providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy" },
        failedBeforeProviderTurn: { schema: "paperclip.failed-before-provider-turn.v1",
          cause: "native_failed_before_provider_turn", technicalCause: "native_provider_artifacts_transfer_timeout",
          proof: { source: "runner_ledger", noProviderTurn: true, provenAt: finishedAt.toISOString() } } } }).returning();
    const hold = await saveFailure(db, run!, leaseId, providerLeaseId, options);
    if (!options.mode || options.mode === "reblock") {
      // A real dependency decision from the previous turn, not a dangling decision id.
      const assessmentId = randomUUID(), decisionId = randomUUID();
      const owner = { companyId, issueId, runId: prior.id };
      const [published] = writer ? await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, prior.id)) : [];
      const contractId = published?.completionContractId ?? randomUUID(), resultId = published?.id ?? randomUUID();
      if (!writer) {
        await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 2,
          schemaVersion: "1", policyVersion: "1", risk: "low", completionAuthority: "agent",
          incompleteCriteriaPolicy: "block", contractJson: {}, canonicalSha256: randomUUID(),
          createdByActorType: "system", createdByActorId: "test" });
        await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, prior.id));
        await db.insert(nativeRunResults).values({ ...owner, id: resultId, completionContractId: contractId,
          serverFingerprint: randomUUID(), schemaStatus: "accepted", resultJson: {}, canonicalSha256: randomUUID() });
      }
      const [before] = await db.select().from(issues).where(eq(issues.id, issueId));
      await db.insert(workAssessments).values({ ...owner, id: assessmentId, contractId, resultId, triggerKind: "run_result",
        triggerActorCompanyId: companyId, priorIssueStatus: before!.status, priorStatusVersion: before!.statusVersion,
        policyVersion: "1", assessmentJson: {}, inputDigest: randomUUID() });
      const now = new Date();
      const unblockDescriptor = { owner: { agentId }, action: "Await upstream export" };
      await db.insert(statusDecisions).values({ ...owner, id: decisionId, assessmentId, decisionVersion: before!.statusVersion + 1,
        policyVersion: "1", fromStatus: before!.status, toStatus: "blocked", reasonCode: "durable_dependency_blocker_bound",
        decisionJson: { projectedStatusVersion: before!.statusVersion + 1, unblockDescriptor },
        decisionDigest: randomUUID(), applicationState: "applied", appliedAt: now });
      await db.update(issues).set({ status: "blocked", blockedTransitionAt: now, unblockDescriptor,
        lastStatusDecisionId: decisionId, statusVersion: before!.statusVersion + 1 }).where(eq(issues.id, issueId));
      // The native committer names the decision, not the dependency IDs in the HTTP patch.
      await db.insert(activityLog).values({ companyId, entityType: "issue", entityId: issueId, runId: prior.id,
        actorType: "system", actorId: "native-status-committer", action: "issue.updated", createdAt: now,
        details: { source: "native_status_decision", assessmentId, decisionId, fromStatus: before!.status,
          toStatus: "blocked", reasonCode: "durable_dependency_blocker_bound", effectCount: 0 } });
    }
    if (options.mode === "reblock") {
      await request(app).patch(`/api/issues/${issueId}`).send({ status: "backlog" }).expect(200);
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blocker!.id));
    }
    if (options.mode === "person" || options.mode === "reblock")
      await request(app).patch(`/api/issues/${issueId}`).send({ status: "blocked",
        unblockDescriptor: { owner: "board", action: "Wait for the operator." } }).expect(200);
    return { db, companyId, agentId, senderId, issueId, userId, runId, priorRunId: prior.id, source: run!, hold, sessionId, blockerId: blocker!.id };
  }

  async function saveFailure(db: ReturnType<typeof createDb>, run: typeof heartbeatRuns.$inferSelect,
    leaseId: string, providerLeaseId: string, options: SeedOptions = {}) {
    const { id: runId, companyId, agentId, issueId, finishedAt } = run;
    if (!issueId || !finishedAt) throw new Error("Expected failed task run");
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_failed_before_provider_turn", recoveryState: "blocked" });
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      provider: "daytona", providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } }).returning();
    expect(await preserveNativeFailedWorkspace(db, run!)).toBeTruthy();
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`));
    expect(hold).toMatchObject({ cause: "native_continuation_requires_reconciliation", status: "resolved", outcome: "blocked",
      evidence: { automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId } } });
    if (options.providerWork) {
      if (options.providerWork === "result") {
        const contractId = randomUUID();
        await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
          schemaVersion: "1", policyVersion: "1", risk: "low", completionAuthority: "agent",
          incompleteCriteriaPolicy: "block", contractJson: {}, canonicalSha256: randomUUID(),
          createdByActorType: "system", createdByActorId: "test" });
        await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
        await db.insert(nativeRunResults).values({ id: randomUUID(), companyId,
          issueId, runId, completionContractId: contractId, serverFingerprint: randomUUID(), schemaStatus: "rejected",
          resultJson: {}, canonicalSha256: randomUUID() });
      }
      else await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1,
        eventType: options.providerWork === "accepted" ? "turn.accepted" : "provider.event", payload: { turnId: randomUUID() } });
    }
    await options.duringSave?.();
    // Saved-work recovery reached its recorded end state: files saved, hold complete.
    const now = new Date();
    const [copyback] = await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId,
      phase: "workspace_recovery", status: "succeeded", finishedAt: now,
      metadata: { recoveryActionId: hold!.id, leaseId, storage: "remote_workspace", generation: 1 } }).returning();
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId,
      phase: "workspace_finalize", status: "succeeded", finishedAt: now,
      metadata: { owningService: "workspace_recovery", preservationOperationIds: [copyback!.id] } });
    const current = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))[0]!;
    const state = readSystemRecovery(current.evidence) ?? createSystemRecovery(runId);
    await db.update(issueRecoveryActions).set({
      // For an answer during preservation, date the fixture's resolution at the end of the save.
      ...(options.duringSave ? { resolvedAt: now } : {}),
      evidence: { ...current.evidence,
      systemRecovery: { ...state, phase: "reconcile_effects", state: "complete", revision: state.revision + 1,
        policyVersion: 1, preservationOperationIds: [copyback!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered",
        stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } })
      .where(eq(issueRecoveryActions.id, hold!.id));
    await db.update(environmentLeases).set({ status: "released", releasedAt: now, cleanupStatus: "success" })
      .where(eq(environmentLeases.id, lease!.id));
    expect(await getExecutionBlocker(db, companyId, issueId)).toMatchObject({ recoveryActionId: hold!.id });
    if (options.old) await db.update(issueRecoveryActions).set({ createdAt: finishedAt, resolvedAt: finishedAt })
      .where(eq(issueRecoveryActions.id, hold!.id));
    return hold!;
  }

  type Fixture = Awaited<ReturnType<typeof seed>>;
  async function message(f: Fixture, actor: "agent" | "user", body = actor === "user" ? "Check the violet ledger." : "Check the orange ledger.") {
    const { db } = f;
    const author = actor === "agent" ? { authorAgentId: f.senderId } : { authorUserId: f.userId };
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: actor, ...author, body, createdAt: new Date() }).returning();
    const id = comment!.id;
    await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: id, mutation: "comment" },
      requestedByActorType: actor, requestedByActorId: actor === "agent" ? f.senderId : f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
    return id;
  }

  async function saveMessages(f: Fixture) {
    const { db } = f;
    const heartbeat = heartbeatService(db);
    const agentCommentId = await message(f, "agent");
    const personCommentId = await message(f, "user");
    const savedBeforeBlocker = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.agentId, f.agentId))).orderBy(asc(agentWakeupRequests.requestedAt));
    // Blocker route: the task's last blocker ends.
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.blockerId));
    await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
      allowRunCoalescing: false, requestedByActorType: "system",
      payload: { issueId: f.issueId, resolvedBlockerIssueId: f.blockerId },
      idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: f.issueId, resolvedBlockerIssueId: f.blockerId }),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_blockers_resolved",
        resolvedBlockerIssueId: f.blockerId } });
    return { agentCommentId, personCommentId, blockerId: f.blockerId, savedBeforeBlocker };
  }

  const sweep = async (client = db, at?: Date) => {
    const heartbeat = heartbeatService(client);
    for (let pass = 0; pass < 3; pass += 1) {
      await settleUnrecoverableExecutions(client, at);
      await deliverReconciledExecutions(client, heartbeat.wakeup);
      await heartbeat.resumeDeferredExecutionReceipts({});
      await heartbeat.resumeQueuedRuns();
    }
    await heartbeat.drainActiveRunExecutions();
  };

  const successors = (f: Fixture) => f.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, f.issueId),
    ne(heartbeatRuns.id, f.runId), ne(heartbeatRuns.id, f.priorRunId)));
  const task = async (f: Fixture) => (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!;

  it.each(["person", "reblock"] as const)("respects a later board block: %s", async mode => {
    const f = await seed({ mode });
    const before = await task(f);
    expect(before.status).toBe("blocked");
    for (const actor of [null, "agent", "user"] as const) {
      if (actor === "user") {
        await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: "Continue, please." }).expect(201);
      } else if (actor) await message(f, actor);
      await sweep();
      if (actor === "user" && mode === "person") {
        // On the unmodified base this person's own saved comment resumes the direct block.
        expect(await successors(f)).toHaveLength(1);
        const readBack = await request(app).get(`/api/issues/${f.issueId}`).expect(200);
        expect(readBack.body.status).toBe("todo");
        continue;
      }
      const readBack = await request(app).get(`/api/issues/${f.issueId}`).expect(200);
      expect(readBack.body.status).toBe("blocked");
      expect(await successors(f), actor ?? "bounded pass").toHaveLength(0);
      expect(await task(f)).toMatchObject({ status: "blocked", statusVersion: before.statusVersion,
        lastStatusDecisionId: before.lastStatusDecisionId, blockedTransitionAt: before.blockedTransitionAt });
    }
  }, 90_000);

  it("two bounded passes do not revisit an old hold without new input", async () => {
    const f = await seed({ mode: "plain", old: true });
    for (let pass = 0; pass < 2; pass++) {
      const candidates = await heldExecutionsAwaitingFreshContinuation(db, new Date(), 5);
      expect.soft(candidates.map(row => row.id)).not.toContain(f.hold.id);
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
      await heartbeatService(db).resumeQueuedRuns();
      expect(await successors(f)).toHaveLength(0);
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ recoveryActionId: f.hold.id });
    }
  }, 60_000);

  async function duringSetup(f: Fixture, actor: "user" | "agent", beforeEndMs = 30_000, body?: string) {
    const id = await message(f, actor, body);
    const at = new Date(f.source.finishedAt!.getTime() - beforeEndMs);
    // Restore the historical order, with both the comment and its saved wake inside setup.
    await f.db.update(issueComments).set({ createdAt: at, updatedAt: at }).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.issueId), eq(issueComments.id, id)));
    await f.db.update(agentWakeupRequests).set({ requestedAt: at }).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`, sql`${agentWakeupRequests.payload}->>'commentId' = ${id}`));
    return { id, source: f.source };
  }

  it("an agent message saved before resolution is not a new request", async () => {
    const f = await seed({ mode: "plain" });
    await duringSetup(f, "agent");
    expect((await heldExecutionsAwaitingFreshContinuation(db, new Date(), 5)).map(row => row.id)).not.toContain(f.hold.id);
    await sweep();
    expect(await successors(f)).toHaveLength(0);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ recoveryActionId: f.hold.id });
  }, 60_000);

  it("a person's unheard message during setup starts one run, not another when that start fails too", async () => {
    const f = await seed({ mode: "plain" });
    const { id, source } = await duringSetup(f, "user");
    expect((await heldExecutionsAwaitingFreshContinuation(db, new Date(), 5)).map(row => row.id)).toContain(f.hold.id);
    await sweep();
    const runs = await successors(f);
    expect(runs).toMatchObject([{ contextSnapshot: { wakeCommentIds: [id] } }]);
    // Persist the same setup failure for that actual successor, before it can take a turn.
    const leaseId = randomUUID(), providerLeaseId = randomUUID(), now = new Date();
    const [next] = await db.update(heartbeatRuns).set({ status: "failed", nativeIssueId: f.issueId, runtimeMode: "native",
      startedAt: now, finishedAt: now, nativePhase: "terminal_failure", errorCode: source.errorCode, error: source.error,
      resultJson: source.resultJson, runnerProfileJson: { ...source.runnerProfileJson, nativeWorkspaceSync: {
        ...source.runnerProfileJson!.nativeWorkspaceSync as object, leaseId, providerLeaseId } } })
      .where(eq(heartbeatRuns.id, runs[0]!.id)).returning();
    const second = await saveFailure(db, next!, leaseId, providerLeaseId);
    // Even a new receipt on the next hold cannot make the original message newer than this start.
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, requestedAt: new Date(),
      payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait}', ${JSON.stringify({
        reason: "execution_recovery", recoveryActionId: second.id })}::jsonb)` }).where(eq(agentWakeupRequests.id, next!.wakeupRequestId!));
    expect((await heldExecutionsAwaitingFreshContinuation(db, new Date(), 5)).map(row => row.id)).not.toContain(second.id);
    await sweep();
    expect((await successors(f)).map(run => run.id)).toEqual([next!.id]);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ recoveryActionId: second.id });
  }, 60_000);

  it.each(["failure", "board"] as const)("uses creation without a start and respects the owner of a later Block: %s", async owner => {
    const f = await seed({ mode: "plain" });
    const { id, source } = await duringSetup(f, "user");
    await db.update(heartbeatRuns).set({ startedAt: null }).where(eq(heartbeatRuns.id, f.runId));
    const [blocked] = await db.update(issues).set({ status: "blocked", blockedTransitionAt: source.finishedAt })
      .where(eq(issues.id, f.issueId)).returning();
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      nativeFailureBlock: { runId: f.runId, statusVersion: blocked!.statusVersion } })}::jsonb` }).where(eq(issueRecoveryActions.id, f.hold.id));
    if (owner === "board") await request(app).patch("/api/issues/" + f.issueId).send({ status: "blocked",
      unblockDescriptor: { owner: "board", action: "Keep on hold." } }).expect(200);
    await sweep();
    expect((await request(app).get("/api/issues/" + f.issueId).expect(200)).body.status).toBe(owner === "board" ? "blocked" : "todo");
    expect((await successors(f)).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual(owner === "board" ? [] : [[id]]);
  }, 60_000);

  it.each(["failure", "board"] as const)("a message that waited when the setup failed is heard, also when the block is noted on an older start's hold: %s", async owner => {
    const f = await seed({ mode: "plain" });
    const { id, source } = await duringSetup(f, "user");
    const [blocked] = await db.update(issues).set({ status: "blocked", blockedTransitionAt: source.finishedAt })
      .where(eq(issues.id, f.issueId)).returning();
    const at = new Date(source.createdAt.getTime() - 60_000);
    const [older] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status: "failed",
      nativePhase: "terminal_failure", errorCode: "native_session_interrupted", contextSnapshot: { issueId: f.issueId }, createdAt: at, startedAt: at, finishedAt: at }).returning();
    await db.insert(nativeRunFinalizations).values({ runId: older!.id, companyId: f.companyId, issueId: f.issueId, phase: "terminal_failure", failureCode: "native_session_interrupted", recoveryState: "blocked", createdAt: at, updatedAt: at });
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "active", ownerType: "system", returnOwnerAgentId: f.agentId,
      cause: "native_session_interrupted", fingerprint: `older:${older!.id}`, nextAction: "Resume.", createdAt: at, updatedAt: at,
      evidence: { runId: older!.id, nativeFailureBlock: { runId: f.runId, statusVersion: blocked!.statusVersion }, freshContinuationCheck: { kind: "successor_exists", checks: 1, reason: null, checkedAt: at.getTime(), nextCheckAt: null } } });
    // As the wake queue leaves it when only the older start's hold is open: the block is noted there and nowhere else.
    expect(await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), sql`${issueRecoveryActions.evidence} ? 'nativeFailureBlock'`))).toHaveLength(1);
    if (owner === "board") await request(app).patch("/api/issues/" + f.issueId).send({ status: "blocked",
      unblockDescriptor: { owner: "board", action: "Keep on hold." } }).expect(200);
    await sweep();
    expect((await successors(f)).filter(run => run.id !== older!.id).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual(owner === "board" ? [] : [[id]]);
    expect((await request(app).get("/api/issues/" + f.issueId).expect(200)).body.status).toBe(owner === "board" ? "blocked" : "todo");
  }, 60_000);

  it("an older message alone cannot restart setup, but remains owed with a new request", async () => {
    const f = await seed({ mode: "plain" });
    const { id, source } = await duringSetup(f, "user");
    await db.update(issueComments).set({ createdAt: source.startedAt!, updatedAt: source.startedAt! }).where(eq(issueComments.id, id));
    await sweep();
    expect(await successors(f)).toEqual([]);
    const later = await message(f, "user");
    await sweep();
    expect((await successors(f)).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[id, later]]);
  }, 60_000);

  it("a saved message cannot run while a dependency is open", async () => {
    const f = await seed();
    await message(f, "user");
    await sweep();
    expect(await successors(f)).toHaveLength(0);
    expect((await task(f)).status).toBe("blocked");
  }, 60_000);

  it("honors an explicit fresh conversation on a saved message", async () => {
    const f = await seed({ mode: "plain", fresh: true });
    await message(f, "user");
    await sweep();
    const runs = await successors(f);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.forceFreshSession).toBe(true);
    // sessionIdBefore is the historical pointer at enqueue; preparation resets on forceFreshSession.
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.hold.id));
    expect(freshContinuationKeepsSession(action!.evidence)).toBe(false);
  }, 60_000);

  it("a last blocker that finished no later than resolution cannot wake the hold", async () => {
    const f = await seed({ old: true });
    const completedAt = new Date();
    await db.update(issues).set({ status: "done", completedAt }).where(eq(issues.id, f.blockerId));
    await db.update(issueRecoveryActions).set({ resolvedAt: completedAt }).where(eq(issueRecoveryActions.id, f.hold.id));
    await sweep();
    expect(await successors(f)).toHaveLength(0);
    expect((await task(f)).status).toBe("blocked");
  }, 60_000);

  // Exercise the same arrivals with a later board Block. No comment or
  // dependency completion may supersede that decision on the next sweep.
  async function boardVeto(actors: Array<"agent" | "user">, dependency = false) {
    const f = await seed({ mode: "plain", unsaved: true });
    if (dependency) await db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.blockerId,
      relatedIssueId: f.issueId, type: "blocks" });
    for (const actor of actors) await message(f, actor);
    await request(app).patch("/api/issues/" + f.issueId).send({ status: "blocked",
      unblockDescriptor: { owner: "board", action: "Wait for approval" } }).expect(200);
    const blocked = await task(f);
    if (dependency) await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.blockerId));
    await sweep();
    expect(await successors(f)).toEqual([]);
    expect(await task(f)).toMatchObject({ status: "blocked", statusVersion: blocked.statusVersion });
  }

  it("two independent servers see the same blocker end but start just one continuation", async () => {
    await boardVeto(["user"], true);
    const f = await seed({ old: true, unsaved: true });
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.blockerId));
    const other = createDb(temporary.connectionString, { maxConnections: 3 });
    try {
      await Promise.all([db, other].map(async client => {
        await settleUnrecoverableExecutions(client);
        await deliverReconciledExecutions(client, heartbeatService(client).wakeup);
      }));
    } finally {
      await other.$client.end();
    }
    await sweep();
    const runs = await successors(f);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.sessionIdBefore).toBeNull();
    expect(runs[0]!.contextSnapshot?.forceFreshSession).toBe(true);
    // Also release an unsaved task with waiting input, not just the empty restart.
    const waiting = await seed({ old: true, unsaved: true });
    const owed = await message(waiting, "user");
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, waiting.blockerId));
    await sweep();
    const released = await successors(waiting);
    expect(released).toMatchObject([{ sessionIdBefore: null, contextSnapshot: { forceFreshSession: true, wakeCommentIds: [owed] } }]);
  }, 90_000);

  it("two saved agent messages are delivered together when the release drain goes first", async () => {
    const f = await seed({ mode: "plain" });
    const ids = [await message(f, "agent"), await message(f, "agent")];
    await settleUnrecoverableExecutions(db);
    await heartbeatService(db).resumeDeferredExecutionReceipts({});
    await sweep();
    const runs = await successors(f);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toEqual(ids);
    expect(runs[0]!.contextSnapshot?.previousRunId).toBe(f.runId);
    expect(runs[0]!.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  describe("a published native conversation", () => {
    const open = piConversationFixture();

    async function published() {
      resetProcessRunAdmissionForTests();
      try {
        const t = await open(undefined, true);
        expect(t.first.nativeSessionId).toBeTruthy();
        return t;
      } finally {
        closeProcessRunAdmission();
      }
    }

    async function dispatched(t: Conversation, id: string, keep: boolean, users: number | "answer", peers: number, timerId?: string) {
      resetProcessRunAdmissionForTests();
      try {
        const all = (await t.drain()).filter(run => run.id !== timerId);
        expect(all).toHaveLength(3);
        const run = all[2]!;
        expect(run.id).toBe(id);
        expect(run.status, run.error ?? "delivered").toBe("succeeded");
        expect(run.nativeSessionId).toBeTruthy();
        expect(run.nativeSessionId === t.first.nativeSessionId).toBe(keep);
        expect(await t.opens()).toEqual(["thread/start:-", keep ? t.resume : "thread/start:-"]);
        const occurrences = async (file: string) => (await readFile(join(t.root, file), "utf8")).trim().split("\n").map(Number);
        const deliveries = await occurrences("deliveries");
        // The card and its summary can repeat the answer text within one provider turn.
        if (users === "answer") expect(deliveries.map(count => count > 0)).toEqual([false, true]);
        else expect(deliveries).toEqual([0, users]);
        expect(await occurrences("edited")).toEqual([0, peers]);
        console.info("setup conversation", t.first.nativeSessionId, run.nativeSessionId, users, peers, deliveries);
      } finally {
        closeProcessRunAdmission();
      }
    }

    it.each(["agent", "user"] as const)("an old hold resumes for a new %s message alone", async actor => {
      await boardVeto([actor]);
      const t = await published();
      const forceFreshSession = actor === "agent";
      const f = await seed({ mode: "plain", fresh: forceFreshSession }, t);
      const id = await message(f, actor);
      // Run the bounded pass three days later, without backdating the published writer.
      await sweep(t.db, new Date(Date.now() + 3 * 86400_000));
      const runs = await successors(f);
      expect(runs).toHaveLength(1);
      expect(runs[0]!.contextSnapshot?.wakeCommentIds).toEqual([id]);
      expect(runs[0]!.contextSnapshot?.forceFreshSession === true).toBe(forceFreshSession);
      await dispatched(t, runs[0]!.id, !forceFreshSession, Number(actor === "user"), Number(actor === "agent"));
    }, 90_000);

    async function openBoard(t: Conversation) {
      const origin = "http://127.0.0.1:3100";
      const board = await createApp(t.db, { uiMode: "none", serverPort: 3100, bindHost: "127.0.0.1",
        deploymentMode: "authenticated", deploymentExposure: "private", allowedHostnames: ["127.0.0.1"],
        authReady: true, authPublicBaseUrl: origin, companyDeletionEnabled: false, managedPluginAutoInstall: [],
        decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(t.heartbeat.wakeup) },
        storageService: createStorageService(createLocalDiskStorageProvider(join(t.root, "storage"))) });
      const { token } = await boardAuthService(t.db).createNamedBoardApiKey({ companyId: t.companyId, userId: t.owner, name: "Owner" });
      return { board, api: request.agent(board).set("Origin", origin).set("Authorization", "Bearer " + token) };
    }

    async function askAboutLedger(t: Conversation) {
      const issue = { companyId: t.companyId, id: t.issueId };
      const cards = issueThreadInteractionService(t.db);
      const card = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
        sourceRunId: t.first.id, payload: { version: 1, questions: [{ id: "ledger", prompt: "Which report?",
          selectionMode: "single", required: true, allowOther: true, options: [{ id: "default", label: "March" }] }] } },
        { agentId: t.agentId, runId: t.first.id });
      expect(card.status).toBe("pending");
      const answer = async () => {
        await cards.answerQuestions(issue, card.id, { answers: [{ questionId: "ledger", optionIds: [],
          otherText: "Check the violet ledger." }] }, { userId: t.owner });
        await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).deliver(card.id);
      };
      return { card, answer };
    }

    it.each(["one person", "two people"])("comment then card answer across a failed setup: %s", async who => {
      const t = await published(), { card, answer } = await askAboutLedger(t);
      const userId = who === "one person" ? t.owner : randomUUID();
      if (userId !== t.owner) {
        await t.db.insert(authUsers).values({ id: userId, name: "Member", email: userId + "@example.test", createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
      }
      const f = await seed({ mode: "plain", setupStart: t.first.finishedAt! }, t);
      expect(f.source.finishedAt!.getTime() - f.source.startedAt!.getTime()).toBeGreaterThan(1);
      const { id } = await duringSetup({ ...f, userId }, "user", 1, "Check the orange ledger.");
      await answer();
      await sweep(t.db);
      expect(await successors(f)).toHaveLength(1);
      resetProcessRunAdmissionForTests();
      try {
        await t.drain();
      } finally {
        closeProcessRunAdmission();
      }
      await sweep(t.db);
      const runs = await successors(f).orderBy(asc(heartbeatRuns.createdAt));
      expect(runs.map(run => run.status)).toEqual(["succeeded", "succeeded"]);
      expect(runs.map(run => run.responsibleUserId)).toEqual([userId, t.owner]);
      expect(runs[0]!.contextSnapshot?.wakeCommentIds).toEqual([id]);
      expect(runs[1]!.contextSnapshot?.interactionId).toBe(card.id);
      // History can show both texts. Check which request the real Runner was given to work on.
      const openings = (await t.inputs()).map(line => JSON.parse(JSON.parse(line).map((item: { text: string }) => item.text).join("")));
      expect(openings).toHaveLength(3);
      expect(openings[1].task.prompt).toContain("Check the orange ledger.");
      expect(openings[1].interactionResponses).toEqual([]);
      expect(openings[2].completion.criterionIds).toContain("human_response");
      expect(JSON.parse(openings[2].events).humanResponses).toMatchObject([
        { id: card.id, result: { answers: [{ questionId: "ledger", otherText: "Check the violet ledger." }] } },
      ]);
    }, 120_000);

    it.each(["during save", "after resolution", "then Block"] as const)("card answer %s after failed setup", async when => {
      const t = await published();
      const { card, answer } = await askAboutLedger(t);
      const during = when === "during save";
      const f = await seed({ mode: "plain", duringSave: during ? answer : undefined }, t);
      if (!during) await answer();
      const [wake] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
        eq(agentWakeupRequests.idempotencyKey, "question-response:" + card.id)));
      expect(wake).toMatchObject({ status: "deferred_issue_execution", requestedByActorId: t.owner, runId: null,
        payload: { interactionId: card.id, interactionStatus: "answered", executionWait: { recoveryActionId: f.hold.id } } });
      const [hold] = await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.hold.id));
      expect(wake!.requestedAt > f.source.startedAt!).toBe(true);
      expect(wake!.requestedAt < hold!.resolvedAt!).toBe(during);
      if (when === "then Block") {
        const { board, api } = await openBoard(t);
        try {
          await api.patch("/api/issues/" + f.issueId).send({ status: "blocked",
            unblockDescriptor: { owner: "board", action: "Wait for approval" } }).expect(200);
        } finally {
          await board.locals.paperclipShutdown();
        }
      }
      const listed = (await heldExecutionsAwaitingFreshContinuation(t.db, new Date(), 5)).some(row => row.id === f.hold.id);
      await sweep(t.db);
      const runs = await successors(f);
      console.info("setup card", when, f.issueId, "listed", listed, "runs", runs.map(run => [run.id, run.status]));
      if (when === "then Block") {
        expect(runs).toHaveLength(0);
        expect((await t.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]?.status).toBe("blocked");
        return;
      }
      expect(runs).toHaveLength(1);
      expect(listed).toBe(true);
      expect(runs[0]!.contextSnapshot?.interactionId).toBe(card.id);
      await dispatched(t, runs[0]!.id, true, "answer", 0);
      await sweep(t.db);
      expect(await successors(f)).toHaveLength(1);
    }, 90_000);

    it.each([
      ["no task", false],
      ["the prerequisite", true],
      ["action only", false],
      ["action then name the prerequisite", false],
      ["action withdrawn", true],
      ["assignee action", true],
      ["named wait then action withdrawn", true],
      ["bare Block then action withdrawn", false],
    ] as const)("dependency after failed setup: %s", async (change, resumes) => {
      const t = await published();
      const f = await seed({}, t);
      const { board, api } = await openBoard(t);
      try {
        const path = "/api/issues/" + f.issueId;
        const before = (await api.get(path).expect(200)).body;
        expect(before.status).toBe("blocked");
        const nameTask = () => api.patch(path).send({ status: "blocked", blockedByIssueIds: [f.blockerId] }).expect(200);
        if (change === "no task" || change === "bare Block then action withdrawn")
          await api.patch(path).send({ status: "blocked" }).expect(200);
        if (change === "the prerequisite" || change === "named wait then action withdrawn") await nameTask();
        let timerId: string | undefined;
        if (change === "assignee action") {
          // Attribute the edit to the assignee's own timer, not to the failed task run.
          const key = await agentService(t.db).createApiKey(t.agentId, "Assignee", { kind: "standard" }, { responsibleUserId: t.owner });
          timerId = randomUUID();
          await t.db.insert(heartbeatRuns).values({ id: timerId, companyId: t.companyId, agentId: t.agentId,
            invocationSource: "timer", status: "running", startedAt: new Date(), responsibleUserId: t.owner });
          await request(board).patch(path).set("Authorization", "Bearer " + key.token).set("X-Paperclip-Run-Id", timerId)
            .send({ unblockDescriptor: { owner: { agentId: t.agentId }, action: "Wait for the export." } }).expect(200);
          await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, timerId));
        } else if (change.includes("action")) {
          await api.patch(path).send({ unblockDescriptor: { owner: "board", action: "Wait for the bank." } }).expect(200);
          if (change === "action then name the prerequisite") await nameTask();
          if (change.endsWith("withdrawn")) await api.patch(path).send({ unblockDescriptor: null }).expect(200);
        }
        const edited = (await api.get(path).expect(200)).body;
        expect(edited.status).toBe("blocked");
        if (change.endsWith("withdrawn")) expect(edited.unblockDescriptor).toBeNull();
        if (change === "assignee action") expect(edited.unblockDescriptor.owner).toEqual({ agentId: t.agentId });
        if (change === "action only" || change === "action then name the prerequisite") expect(edited.unblockDescriptor.owner).toBe("board");
        await sweep(t.db);
        expect(await successors(f)).toHaveLength(0);
        await api.patch("/api/issues/" + f.blockerId).send({ status: "done" }).expect(200);
        await t.heartbeat.drainActiveRunExecutions();
        await sweep(t.db);
        const runs = await successors(f);
        console.info("setup Blocked", change, f.issueId, before.statusVersion, edited.statusVersion, runs.map(run => [run.id, run.status]));
        if (!resumes) {
          expect(runs).toHaveLength(0);
          expect((await api.get(path).expect(200)).body.status).toBe("blocked");
          return;
        }
        expect(runs).toHaveLength(1);
        expect(runs[0]!.contextSnapshot?.previousRunId).toBe(f.runId);
        await dispatched(t, runs[0]!.id, true, 0, 0, timerId);
        await sweep(t.db);
        expect(await successors(f)).toHaveLength(1);
        expect((await api.get(path).expect(200)).body.status).not.toBe("blocked");
      } finally {
        await board.locals.paperclipShutdown();
      }
    }, 90_000);

    it("its saved comments and its last blocker's end start one run, on the same conversation, each message once", async () => {
      await boardVeto(["user", "agent", "agent", "user"], true);
      const t = await published();
      const { db } = t;
      const f = await seed({}, t);
      // A bounded pass before the arrivals leaves the row alone while its blocker is open.
      await settleUnrecoverableExecutions(db);
      await heartbeatService(db).resumeQueuedRuns();
      const first = await message(f, "user");
      const second = await message(f, "agent");
      const { agentCommentId, personCommentId } = await saveMessages(f);
      await sweep(db);
      const runs = await successors(f);
      const continuations = runs.filter(run => run.contextSnapshot?.previousRunId === f.runId);
      expect(continuations).toHaveLength(1);
      const next = continuations[0]!;
      expect(next.contextSnapshot?.forceFreshSession).toBeUndefined();
      expect(next.contextSnapshot?.preTurnRetrySession).toMatchObject({ lastRunId: t.first.id, sessionId: f.sessionId });
      expect(runs).toHaveLength(1);
      expect(next.contextSnapshot?.wakeCommentIds).toEqual([first, second, agentCommentId, personCommentId]);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.hold.id));
      expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
      expect(freshContinuationKeepsSession(hold!.evidence)).toBe(true);
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
      const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.agentId),
        ne(agentWakeupRequests.id, t.first.wakeupRequestId!)));
      expect(wakes.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
      expect(wakes.every(wake => wake.runId === next.id || wake.status === "coalesced")).toBe(true);
      const [issueAfter] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(issueAfter!.status).toBe("todo");
      await dispatched(t, next.id, true, 2, 2);
    }, 60_000);
  });

  it("keeps the resolved hold for a person when the source run recorded provider work", async () => {
    for (const providerWork of ["accepted", "event", "result"] as const) {
      const f = await seed({ providerWork });
      for (let pass = 0; pass < 2; pass += 1) await settleUnrecoverableExecutions(db);
      await heartbeatService(db).resumeQueuedRuns();
      const { savedBeforeBlocker } = await saveMessages(f);
      await sweep();
      const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        ne(heartbeatRuns.id, f.runId), ne(heartbeatRuns.id, f.priorRunId)));
      expect(runs, providerWork).toEqual([]);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.hold.id));
      expect(hold).toMatchObject({ status: "resolved", outcome: "blocked",
        evidence: { automaticRecovery: { replay: "blocked", runId: f.runId } } });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId), providerWork).toMatchObject({ recoveryActionId: f.hold.id });
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
      const current = new Map(wakes.map(wake => [wake.id, wake]));
      for (const wake of savedBeforeBlocker) expect(current.get(wake.id)?.runId, providerWork).toBeNull();
      expect([...current.values()].every(wake => wake.runId === null && ["deferred_issue_execution", "skipped"].includes(wake.status)), providerWork).toBe(true);
      expect([...current.values()].some(wake => wake.requestedByActorType === "user" && wake.status === "deferred_issue_execution"), providerWork).toBe(true);
    }
  }, 90_000);

  it("the existing bounded listing indexes the no-provider-work rows under force_generic_plan", async () => {
    const f = await seed({ old: true });
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.blockerId));
    const now = new Date();
    const { result, queries } = await captureClientQueries(db, () => heldExecutionsAwaitingFreshContinuation(db, now, 5));
    expect(result.map(row => row.id)).toContain(f.hold.id);
    const query = queries.find(q => q.query.includes('from "issue_recovery_actions" inner join "issues"'));
    expect(query).toBeDefined();
    const planDb = createDb(temporary.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    const plan = await explainGenericPlan(planDb, query!, { disableSeqScan: true }).finally(() => planDb.$client.end({ timeout: 1 }));
    expect(plan.some(node => node.type === "Seq Scan" && node.relation === "issue_recovery_actions")).toBe(false);
    expect(plan.some(node => node.index === "issue_recovery_actions_held_fresh_continuation_idx")).toBe(true);
    expect(query!.query).toMatch(/limit/i);
  }, 60_000);
});
