import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, companies, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, executionWorkspaceSnapshots, workspaceOperations } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { recoverRetainedWorkspace } from "../../services/workspace-recovery.js";
import { settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests, settleStoppedFilesHold } from "../../services/fresh-continuation-fallback.js";
import { registerCancelledWorkspacePreservationWork } from "../../services/native-runtime/native-failed-workspace-recovery.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { issueService } from "../../services/issues.js";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { boardActor, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A review is stopped for a newer push, and its continuation gives up the old workspace. The files hold of the stopped run is
// written after that, already closed as blocked: its save can only fail, and its receipt refuses every later run of the task.
// Real webhook route, Stop, preservation worker, recovery and wake queue on PostgreSQL. GitHub's replies and the box are synthetic.
describeEmbeddedPostgres("the files hold of a review whose workspace was already given up", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  async function stoppedReview(kind: "first delivery" | "automatic retry", continued = true) {
    const db = h.db;
    resetBacklogContinuationPacingForTests(db);
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    // Every run that the queue starts is observed, then ended before a model call.
    const starts: string[] = [];
    const heartbeat = heartbeatService(db, { beforeRunAttempt: async id => {
      starts.push((await h.readHeartbeatRunsById(id))[0]!.wakeupRequestId!);
      await heartbeat.cancelRun(id, "End test after the review starts", { resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" } });
    } });
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); vi.unstubAllEnvs(); });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    f.wakeup.mockImplementation((id, options) => heartbeat.wakeup(id, { ...options, allowRunCoalescing: false }));
    const oldHead = "e".repeat(40), newHead = "f".repeat(40);
    let head = oldHead;
    const pull = () => ({ number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: head }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull()) : undefined);
    const deliver = async (action: "reopened" | "synchronize") => {
      const request = github.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action, installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull(),
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } });
      return (await f.service.handleWebhook(f.endpoint.publicId, "github", request)).status;
    };
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)).orderBy(agentWakeupRequests.requestedAt);
    const processed = (id: string) => expect.poll(async () => (await h.readChatActionsById(id))[0]?.status, { timeout: 10_000 }).toBe("processed");
    expect(await deliver("reopened")).toBe(202);
    await expect.poll(async () => (await wakes()).length, { timeout: 10_000 }).toBe(1);
    const [first] = await wakes();
    await processed(first.id);
    const [conversation] = await h.readChatConversationsByEndpointId(f.endpoint.id);
    const issueId = conversation.issueId;
    let runId = first.runId!;
    if (kind === "automatic retry") {
      // As f7eb69c9 on SMA-15783: the delivery's own run failed, and its automatic retry is the review that gets superseded.
      const [failed] = await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_session_interrupted", startedAt: new Date(),
        finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning();
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, first.id));
      const [retryWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_recovery_action_restored", status: "claimed", payload: { issueId, commentId: first.payload!.wakeCommentId } }).returning();
      const [retry] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "automation", status: "queued",
        responsibleUserId: failed.responsibleUserId, wakeupRequestId: retryWake.id, retryOfRunId: failed.id, scheduledRetryReason: "transient_failure",
        scheduledRetryAttempt: 0, contextSnapshot: { ...failed.contextSnapshot, wakeReason: "issue_recovery_action_restored", retryOfRunId: failed.id } }).returning();
      await db.update(agentWakeupRequests).set({ runId: retry.id }).where(eq(agentWakeupRequests.id, retryWake.id));
      runId = retry.id;
    } else await db.update(agentWakeupRequests).set({ status: "claimed" }).where(eq(agentWakeupRequests.id, first.id));
    const [source] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, issueId,
      startedAt: new Date(), runtimeModeResolvedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
    const workspaceId = randomUUID(), leaseId = randomUUID(), environmentId = randomUUID();
    const location = { environmentId, leaseId, providerLeaseId: randomUUID(), remoteCwd: `/sandbox/.paperclip-workspaces/${workspaceId}` };
    await db.insert(environments).values({ id: environmentId, name: `Review ${environmentId}`, driver: "sandbox" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "remote", name: "Review", providerType: "remote", providerRef: location.remoteCwd,
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null,
        source: { kind: "empty" }, location, writerRunId: runId, dirty: true } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId, status: "in_progress", executionRunId: runId,
      executionAgentNameKey: "maya", executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      environmentId, executionWorkspaceId: workspaceId, provider: "fake", providerLeaseId: location.providerLeaseId,
      status: "active", leasePolicy: "retain_on_failure", metadata: { remoteCwd: location.remoteCwd, driver: "sandbox" } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...source.runnerProfileJson, remoteWorkspace: {
      schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId: location.providerLeaseId,
      remoteCwd: location.remoteCwd, epoch: 1, state: "prepared", snapshotId: null } } }).where(eq(heartbeatRuns.id, runId));
    const pending = async () => (await wakes()).filter(w => w.status === "deferred_issue_execution");
    head = newHead;
    expect(await deliver("synchronize")).toBe(202);
    await expect.poll(pending, { timeout: 10_000 }).toHaveLength(1);
    const [replacement] = await pending();
    await processed(replacement.id);
    const review = githubChatReviewService(db, f.providerFetch, id => heartbeat.cancelRun(id,
      "A replacement GitHub review is queued for the current head",
      { expectedStatus: "running", errorCode: "github_review_superseded", suppressImmediateRecovery: true }));
    await expect(review.execute({ companyId, issueId, agentId, runId }, "begin_review", { reviewedCommit: oldHead })
      .then(value => value, (error: { details?: unknown }) => error.details)).resolves.toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: null, resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run", reasonCode: "cancellation_run_only",
        dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } })}::jsonb` })
      .where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, runId));
    const filesHold = async () => (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.fingerprint, `native-workspace:${runId}`))))[0];
    if (continued) {
      // The rescue of the files is never written down in time. The continuation waits for it as long as it may, then it gives up the old workspace.
      await settleUnrecoverableExecutions(db);
      for (const wait of [6_000, 16 * 60_000, 32 * 60_000]) await continueHeldExecutions(db, new Date(Date.now() + wait));
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
      expect(workspace.metadata).toMatchObject({ remoteWorkspace: { epoch: 2, writerRunId: null }, remoteWorkspaceAbandonedEpochs: [{ runId, epoch: 1 }] });
    } else {
      // No continuation ran. The newer review was admitted in the second of the stop, before the files hold was written.
      const [firstRun] = await h.readHeartbeatRunsById(first.runId!);
      const [queuedReview] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "assignment", status: "queued",
        runtimeMode: "legacy", responsibleUserId: firstRun!.responsibleUserId, wakeupRequestId: replacement.id,
        contextSnapshot: { ...firstRun!.contextSnapshot, wakeCommentId: replacement.payload!.wakeCommentId, wakeCommentIds: [replacement.payload!.wakeCommentId],
          commentId: replacement.payload!.wakeCommentId } }).returning();
      await db.update(agentWakeupRequests).set({ status: "queued", runId: queuedReview!.id }).where(eq(agentWakeupRequests.id, replacement.id));
    }
    /** Recovery has saved the files that the stopped run left. */
    const saveCompletes = async () => {
      const snapshotId = randomUUID(), sha256 = "c".repeat(64), files = (await filesHold())!;
      const [now] = await h.readHeartbeatRunsById(runId);
      await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(), sourceRunId: runId, generation: 1, epoch: 1, status: "committed", sha256 });
      await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1,
        snapshotId, source: { kind: "empty" }, location: null, writerRunId: null, dirty: false } } }).where(eq(executionWorkspaces.id, workspaceId));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...now!.runnerProfileJson, remoteWorkspace: {
        ...(now!.runnerProfileJson!.remoteWorkspace as object), state: "saved", snapshotId } } }).where(eq(heartbeatRuns.id, runId));
      const [saved] = await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
        phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(), metadata: { recoveryActionId: files.id, leaseId,
          providerLeaseId: location.providerLeaseId, snapshotId, generation: 1, sha256, storage: "remote_workspace", epoch: 1 } }).returning();
      await db.update(issueRecoveryActions).set({ evidence: { ...files.evidence, systemRecovery: { ...createSystemRecovery(runId),
        state: "complete", phase: "reconcile_effects", attempts: 1, preservationOperationIds: [saved!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1,
        attemptLimit: 6, retryable: true, requestIds: [] } } }).where(eq(issueRecoveryActions.id, files.id));
    };
    // Only then the server's own worker records the files of the stopped run.
    const recordFiles = async () => {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
      const work = registerCancelledWorkspacePreservationWork(db, coordinator, () => true, async () => true);
      try { await work.ready; } finally { await work.stop(); await coordinator.stop(); }
      expect(errors).toEqual([]);
      expect(await filesHold()).toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" } } });
    };
    const save = async () => recoverRetainedWorkspace({ db, companyId, issueId, runId, actionId: (await filesHold())!.id,
      environmentRuntime: environmentRuntimeService(db) });
    const boxStops = async (state: "stopped" | "destroyed" = "stopped") => {
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
      await db.update(environmentLeases).set({ ...(state === "destroyed" ? { status: "expired", leasePolicy: "reuse_by_environment" } : { status: "released" }),
        releasedAt: new Date(), cleanupStatus: "success", metadata: { ...lease.metadata,
          remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state }) } })
        .where(eq(environmentLeases.id, leaseId));
    };
    const cleanup = async () => heartbeat.resumeRemoteStopComments((await h.readHeartbeatRunsById(runId))[0]!);
    const queue = async (passes = 3) => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
      for (let i = 0; i < passes; i++) {
        await settleUnrecoverableExecutions(db);
        await continueHeldExecutions(db, new Date(Date.now() + 61 * 60_000));
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
      }
    };
    return { deliver, wakes, saveCompletes, db, companyId, issueId, runId, newestId: replacement.id, filesHold, recordFiles, save, boxStops, cleanup, queue, starts,
      withdraw: () => db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, replacement.id)),
      promote: () => heartbeat.resumeDeferredExecutionReceipts({ companyId }),
      settleFiles: () => settleStoppedFilesHold(db, { companyId, issueId, runId }),
      comment: async (body: string) => {
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => { req.actor = boardActor(companyId); next(); });
        app.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service }));
        app.use(errorHandler);
        const posted = await request(app).post(`/api/issues/${issueId}/comments`).send({ body });
        expect(posted.status, posted.text).toBe(201);
        return posted.body.id as string;
      },
      request: async () => (await wakes()).find(wake => wake.id === replacement.id)!,
      /** A linked person mentions the bot on the pull request. */
      mention: async (text: string) => {
        const known = new Set((await wakes()).map(wake => wake.id));
        await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", trigger: "mention",
          thread: makeThread({ channelId: "paperclipai/paperclip", id: conversation.externalThreadId }).thread,
          message: makeMessage({ id: String(Math.floor(Math.random() * 1e9)), text: `@${f.endpoint.botUsername} ${text}`, userId: "42", userName: "octocat", mentioned: true }) });
        await expect.poll(async () => (await wakes()).filter(wake => !known.has(wake.id)), { timeout: 10_000 }).toHaveLength(1);
        return (await wakes()).find(wake => !known.has(wake.id))!.id;
      },
      wake: async (id: string) => (await wakes()).find(wake => wake.id === id)!,
      startedComments: async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)))
        .filter(run => run.startedAt && run.id !== runId).flatMap(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? []),
      reviewRuns: async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, replacement.id)))
        .map(run => run.startedAt ? "started" : run.errorCode),
      task: async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]! };
  }
  const refuses = { status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" }, systemRecovery: { state: "exhausted" } } };
  const settled = { status: "resolved", outcome: "restored", resolutionNote: "continued_fresh_from_last_saved" };

  it.each(["first delivery", "automatic retry"] as const)("starts the newest review once when the box stopped before the save was given up (%s)", async kind => {
    const f = await stoppedReview(kind);
    await f.recordFiles();
    await f.boxStops();
    await f.save();
    expect(await f.filesHold()).toMatchObject(settled);
    await f.cleanup();
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it.each(["first delivery", "automatic retry"] as const)("waits for the stop's proof, and starts the newest review once when it comes later (%s)", async kind => {
    const f = await stoppedReview(kind);
    await f.recordFiles();
    await f.save();
    expect(await f.filesHold()).toMatchObject(refuses);
    await f.cleanup();
    await f.queue();
    // No proof yet: the old Runner may still write, so the hold stays and nothing starts.
    expect(await f.filesHold()).toMatchObject(refuses);
    expect(f.starts).toEqual([]);
    await f.boxStops();
    await f.cleanup();
    expect(await f.filesHold()).toMatchObject(settled);
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it("lets a review go that was queued before the files hold was written", async () => {
    const f = await stoppedReview("automatic retry");
    await f.promote();
    await f.recordFiles();
    await f.save();
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect(await f.filesHold()).toMatchObject(settled);
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it("keeps the request of a newer review that came to its turn before the stop's proof, and starts it once after the proof", async () => {
    const f = await stoppedReview("automatic retry");
    await f.promote();
    await f.recordFiles();
    await f.save();
    await f.queue();
    expect(f.starts).toEqual([]);
    expect(await f.reviewRuns()).toEqual(["execution_reconciliation_required"]);
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
    expect((await f.reviewRuns()).sort()).toEqual(["execution_reconciliation_required", "started"]);
  }, 120_000);

  it.each(["before", "after"] as const)("starts a newer review once when the files were saved, and it came to its turn %s the stop's proof", async order => {
    const f = await stoppedReview("first delivery", false);
    await f.recordFiles();
    await f.saveCompletes();
    if (order === "before") {
      await f.queue();
      expect(f.starts).toEqual([]);
    }
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
    expect((await f.reviewRuns()).filter(result => result === "started")).toHaveLength(1);
  }, 120_000);

  // The refused run of the newer review never started. It is no newer work: the rules for a replaced review still hold.
  async function refusedOnce(passes = 3) {
    const f = await stoppedReview("automatic retry");
    await f.promote();
    await f.recordFiles();
    await f.save();
    await f.queue(passes);
    expect(await f.request()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    return f;
  }

  it("starts no second review on reopen after dispatch handed the review request back", async () => {
    // A later recovery pass can update the request. Reopen immediately after dispatch returns it.
    const f = await refusedOnce(1);
    const [refused] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, f.newestId));
    expect(refused).toMatchObject({ errorCode: "execution_reconciliation_required" });
    expect((await f.request()).updatedAt).toEqual(refused!.finishedAt);
    const before = await f.wakes();
    expect(await f.deliver("reopened")).toBe(200);
    expect(await f.wakes()).toEqual(before);
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it("makes no second run for a returned request while the hold stands", async () => {
    const f = await refusedOnce();
    for (let i = 0; i < 4; i += 1) await f.queue();
    expect(await f.reviewRuns()).toEqual(["execution_reconciliation_required"]);
    expect(await f.request()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  }, 120_000);

  it("keeps a returned request waiting while a person's later block stands, and starts it once when the block is lifted", async () => {
    const f = await refusedOnce();
    await issueService(f.db).update(f.issueId, { status: "blocked", actorUserId: "owner-user" });
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect((await f.task()).status).toBe("blocked");
    expect(f.starts).toEqual([]);
    await issueService(f.db).update(f.issueId, { status: "todo", actorUserId: "owner-user" });
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it("keeps a comment that is written beside a returned request when the task is cancelled, and delivers it once after Todo", async () => {
    const f = await refusedOnce();
    const commentId = await f.comment("Please also check the migration.");
    // The page has its answer before the comment's own request is saved. That one waits for the box; after the stop it would start at once.
    await expect.poll(async () => (await f.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(wake => wake.payload?.commentId === commentId).map(wake => [wake.status, (wake.payload!.executionWait as { reason?: string } | undefined)?.reason]), { timeout: 10_000 })
      .toEqual([["deferred_issue_execution", "remote_cleanup"]]);
    await issueService(f.db).update(f.issueId, { status: "cancelled", actorUserId: "owner-user" });
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect(f.starts).toEqual([]);
    await issueService(f.db).update(f.issueId, { status: "todo", actorUserId: "owner-user" });
    await f.queue();
    expect((await f.startedComments()).filter(id => id === commentId)).toEqual([commentId]);
  }, 120_000);

  it("keeps a person's mention that the hold refused, and starts it once after the stop's proof", async () => {
    const f = await stoppedReview("automatic retry");
    await f.withdraw();
    const mention = await f.mention("what do you think of the migration?");
    await f.recordFiles();
    await f.save();
    await f.queue();
    expect(f.starts).toEqual([]);
    expect(await f.wake(mention)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect(f.starts).toEqual([mention]);
  }, 120_000);

  it.each(["owns the run", "holds its row"] as const)("control: waits while a finalizer still %s, although the box has stopped", async how => {
    const f = await stoppedReview("first delivery");
    await f.recordFiles();
    await f.save();
    await f.boxStops();
    const finalizer = eq(nativeRunFinalizations.runId, f.runId);
    if (how === "owns the run") {
      await f.db.update(nativeRunFinalizations).set({ leaseOwner: "controller-2", leaseExpiresAt: new Date(Date.now() + 3_600_000) }).where(finalizer);
      expect(await f.settleFiles()).toBe(false);
      await f.queue();
      expect(f.starts).toEqual([]);
      await f.db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(finalizer);
    } else await f.db.transaction(async tx => {
      await tx.select().from(nativeRunFinalizations).where(finalizer).for("update");
      expect(await f.settleFiles()).toBe(false);
    });
    expect(await f.filesHold()).toMatchObject(refuses);
    // The finalizer is done. The waiting request goes on by itself; no cleanup has to come again.
    await f.queue();
    expect((await f.filesHold())!.evidence.automaticRecovery).not.toMatchObject({ replay: "blocked" });
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  // The committer of a run's result locks the run's finalization, then the task. A cleanup that waited for the first with the
  // task in its hands stopped them both.
  it("doesn't wait for a finalizer that is just writing, and the newest review starts once afterwards", async () => {
    const f = await stoppedReview("first delivery");
    await f.boxStops();
    let cleanup: Promise<unknown> | undefined, ended = false;
    await f.db.transaction(async tx => {
      await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId)).for("update");
      cleanup = f.cleanup().then(() => "ended", error => error).finally(() => { ended = true; });
      const waits = async () => ((await f.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
        and wait_event_type = 'Lock' and query like '%native_run_finalizations%'`)) as unknown as unknown[]).length > 0;
      await expect.poll(async () => ended || await waits(), { timeout: 20_000 }).toBe(true);
      expect.soft(ended).toBe(true);
      await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
    });
    expect(await cleanup).toBe("ended");
    // The sweep of waiting requests looks again.
    await f.queue();
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it("starts the newest review once when nothing had run in the box yet, and the box was destroyed", async () => {
    const f = await stoppedReview("first delivery");
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ processPid: null, processGroupId: null, runnerProfileJson: { remoteWorkspace: { state: "prepared", snapshotId: null } } });
    await f.recordFiles();
    await f.save();
    await f.boxStops("destroyed");
    await f.cleanup();
    await f.queue();
    expect(await f.filesHold()).toMatchObject(settled);
    expect(f.starts).toEqual([f.newestId]);
  }, 120_000);

  it("control: a hold that somebody ended as blocked stays, also after the stop's proof", async () => {
    const f = await stoppedReview("first delivery");
    await f.recordFiles();
    await f.save();
    // Without a waiting request: a newer message has its own way past a hold.
    await f.withdraw();
    const hold = (await f.filesHold())!;
    await f.db.update(issueRecoveryActions).set({ resolvedAt: new Date(hold.resolvedAt!.getTime() + 60_000), resolutionNote: "Keep this blocked." })
      .where(eq(issueRecoveryActions.id, hold.id));
    await f.boxStops();
    await f.cleanup();
    expect(await f.filesHold()).toMatchObject({ ...refuses, resolutionNote: "Keep this blocked." });
    await f.queue();
    expect(await f.filesHold()).toMatchObject({ ...refuses, resolutionNote: "Keep this blocked." });
    expect(f.starts).toEqual([]);
  }, 120_000);

  it("control: a process id that is unknown on this host is no proof that the Runner has ended", async () => {
    const f = await stoppedReview("first delivery");
    await f.recordFiles();
    await f.save();
    // The run was started on another host, and no environment is recorded for it any more.
    const ended = spawnSync(process.execPath, ["-e", ""]).pid;
    await f.db.update(heartbeatRuns).set({ processPid: ended, processStartedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await f.db.delete(environmentLeases).where(eq(environmentLeases.heartbeatRunId, f.runId));
    await f.cleanup();
    await f.queue();
    expect(await f.filesHold()).toMatchObject(refuses);
    expect(f.starts).toEqual([]);
  }, 120_000);

  it("keeps a block that a person set on the task, and starts nothing while it stands", async () => {
    const f = await stoppedReview("first delivery");
    await f.recordFiles();
    await f.save();
    await issueService(f.db).update(f.issueId, { status: "blocked", actorUserId: "owner-user" });
    await f.boxStops();
    await f.cleanup();
    await f.queue();
    expect((await f.task()).status).toBe("blocked");
    expect(f.starts).toEqual([]);
  }, 120_000);

  it.each([true, false])("treats a stopped run that is no review the same only when its continuation is recorded (%s)", async recorded => {
    const f = await stoppedReview("first delivery");
    await f.recordFiles();
    await f.save();
    await f.db.update(heartbeatRuns).set({ errorCode: "cancelled" }).where(eq(heartbeatRuns.id, f.runId));
    await f.withdraw();
    if (!recorded) await f.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuation'` })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), sql`${issueRecoveryActions.evidence} ? 'freshContinuation'`));
    await f.boxStops();
    await f.cleanup();
    expect(await f.filesHold()).toMatchObject(recorded ? settled : refuses);
  }, 120_000);
});
