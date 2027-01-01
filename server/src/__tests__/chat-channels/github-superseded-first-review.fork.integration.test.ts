import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { issueRoutes } from "../../routes/issues.js";
import { errorHandler } from "../../middleware/index.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { queuedCommentIdsFromWakePayload } from "../../services/issue-queued-comment-queue.js";
import { and, eq, sql } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatIdentityLinks, companies, companyMemberships, environmentLeases, environments, executionWorkspaces, issueApprovals,
  heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createPostgresRunDispatchAdapter } from "../../modules/run-dispatch/adapters/postgres.js";
import { continueSweepTaskFromSavedWork } from "../../services/recovery/sweep-saved-work-continuation.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { recordRequiredWorkspaceRestoreFailure } from "../../services/legacy-execution-recovery.js";
import { recoverRetainedWorkspace } from "../../services/workspace-recovery.js";
import { readSystemRecovery } from "../../services/system-recovery-state.js";
import { settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { continueHeldExecutions, ensureFreshContinuation, heldExecutionsAwaitingFreshContinuation, resetBacklogContinuationPacingForTests } from "../../services/fresh-continuation-fallback.js";
import { boardActor, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("a branch moved while the pull request was closed", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  it.each(["superseded", "person stopped", "replacement withdrawn", "two pushes", "last push withdrawn", "assigned sweep",
    "legacy single", "legacy competing", "legacy last withdrawn", "out of order", "unacknowledged steering",
    "repeat old head", "board follow-up", "board release", "push during stop", "head unavailable", "withdraw during read",
    "push after stop", "legacy push after stop", "board before refusal", "other board author", "revoked link", "revoked at dispatch"])(
    "starts only the independently queued head after six unconfirmed stop checks: %s", async scenario => {
    const db = h.db;
    resetBacklogContinuationPacingForTests(db);
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    const heartbeat = heartbeatService(db);
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); vi.unstubAllEnvs(); });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ ...(scenario === "unacknowledged steering" ? { adapterType: "paperclip_runner" } : {}),
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    // Hold capacity until we can observe the independently admitted replacement.
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    // Replace the transport harness's receipt stub with the real queue.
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
      expect((await f.service.handleWebhook(f.endpoint.publicId, "github", request)).status).toBe(202);
    };
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)).orderBy(agentWakeupRequests.requestedAt);
    // The receipt is visible before inbound processing has finished. Do not
    // claim the first run or send a competing push across that boundary.
    const processed = (id: string) => expect.poll(async () => (await h.readChatActionsById(id))[0]?.status,
      { timeout: 10_000 }).toBe("processed");
    await deliver("reopened");
    await expect.poll(async () => (await wakes()).length, { timeout: 10_000 }).toBe(1);
    const [first] = await wakes();
    await processed(first.id);
    const [conversation] = await h.readChatConversationsByEndpointId(f.endpoint.id);
    const issueId = conversation.issueId, runId = first.runId!;
    const [source] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, issueId,
      startedAt: new Date(), runtimeModeResolvedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning();
    expect(source).toMatchObject({ retryOfRunId: null, scheduledRetryReason: null,
      contextSnapshot: { source: "chat:github", chatConversationId: conversation.id } });
    await db.update(agentWakeupRequests).set({ status: "claimed" }).where(eq(agentWakeupRequests.id, first.id));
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
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      environmentId, executionWorkspaceId: workspaceId, provider: "fake", providerLeaseId: location.providerLeaseId,
      status: "active", leasePolicy: "retain_on_failure", metadata: { remoteCwd: location.remoteCwd, driver: "sandbox" } }).returning();
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...source.runnerProfileJson, remoteWorkspace: {
      schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId: location.providerLeaseId,
      remoteCwd: location.remoteCwd, epoch: 1, state: "prepared", snapshotId: null } } }).where(eq(heartbeatRuns.id, runId));
    if (scenario === "unacknowledged steering") await initializeRunIdentity(db, {
      companyId, issueId, runId, responsibleUserId: "owner-user", messageIds: [String(first.payload!.wakeCommentId)], cause: "assignment",
    });
    const board = ["board follow-up", "board release", "board before refusal", "other board author"].includes(scenario);
    const afterStop = scenario.endsWith("push after stop");
    const twoPushes = board || afterStop || ["two pushes", "last push withdrawn", "legacy competing", "legacy last withdrawn", "out of order",
      "unacknowledged steering", "repeat old head", "push during stop", "withdraw during read"].includes(scenario);
    const pending = async () => (await wakes()).filter(w => w.status === "deferred_issue_execution");
    if (scenario === "repeat old head") {
      // The branch leaves the old head and comes back to it. The check worker sees it away and supersedes the first
      // review, so the event for the old head asks for a review again, while the first review's run is still running.
      head = "d".repeat(40);
      await expect.poll(async () => {
        await githubReviewCheckService(db, f.providerFetch).processPending();
        return (await h.readChatGitHubReviewsByEndpointId(f.endpoint.id)).map(review => review.state);
      }, { timeout: 10_000 }).toEqual(["superseded"]);
    }
    if (twoPushes) {
      head = scenario === "repeat old head" ? oldHead : scenario === "out of order" ? newHead : "d".repeat(40);
      await deliver("synchronize");
      await expect.poll(pending, { timeout: 10_000 }).toHaveLength(1);
    }
    const older = (await pending())[0];
    if (older) await processed(older.id);
    let boardId: string | undefined;
    const boardAuthor = scenario === "other board author" ? randomUUID() : "owner-user";
    if (board) {
      if (boardAuthor !== "owner-user") {
        await db.insert(authUsers).values({ id: boardAuthor, email: `${boardAuthor}@example.test`, name: "Second member",
          createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: boardAuthor,
          status: "active", membershipRole: "operator" });
      }
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = boardActor(companyId, boardAuthor); next(); });
      app.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service }));
      app.use(errorHandler);
      const posted = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Please also check the changelog." }).expect(201);
      boardId = posted.body.id;
      expect(boardId).toBeTruthy();
      await expect.poll(async () => (await pending()).flatMap(w => queuedCommentIdsFromWakePayload(w.payload)),
        { timeout: 10_000 }).toContain(boardId);
      expect((await wakes()).find(w => w.payload?.coalescedIntoWakeupRequestId === older.id && w.payload?.commentId === boardId))
        .toMatchObject({ status: "coalesced", requestedByActorId: boardAuthor, runId: null });
    }
    if (scenario === "unacknowledged steering") {
      await expect.poll(async () => (await pending())[0]?.payload?.githubSteering, { timeout: 10_000 }).toBeTruthy();
      // The first steer was not acknowledged. The next push is queued independently.
      await db.update(agents).set({ runtimeConfig: { heartbeat: { chatDelivery: "queue", wakeOnDemand: true, maxConcurrentRuns: 1 } } })
        .where(eq(agents.id, agentId));
    }
    const push = async () => {
      head = scenario === "out of order" ? "d".repeat(40) : newHead;
      await deliver("synchronize");
      await expect.poll(async () => (await pending()).filter(w => w.idempotencyKey?.startsWith("chat-inbound:")),
        { timeout: 10_000 }).toHaveLength(twoPushes ? 2 : 1);
      // The live pull, not the order in which webhooks arrived, determines the new head.
      head = newHead;
      const next = (await pending()).filter(w => w.idempotencyKey?.startsWith("chat-inbound:")).at(scenario === "out of order" ? 0 : -1)!;
      await processed(next.id);
      return next;
    };
    let replacement = scenario === "push during stop" || afterStop ? older : await push();
    expect(replacement).toMatchObject({ source: "assignment", requestedByActorType: "user", runId: null });
    expect(replacement.payload).not.toHaveProperty("chatConversationId");
    const review = githubChatReviewService(db, f.providerFetch, async id => {
      if (scenario === "push during stop") replacement = await push();
      return heartbeat.cancelRun(id, "A replacement GitHub review is queued for the current head",
        { expectedStatus: "running", errorCode: "github_review_superseded", suppressImmediateRecovery: true });
    });
    if (scenario === "person stopped") {
      await heartbeat.cancelRun(runId, "Stop this review", { expectedStatus: "running",
        resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" } });
    } else {
      const refused = await review.execute({ companyId, issueId, agentId, runId }, "begin_review", { reviewedCommit: oldHead })
        .catch((error: { details?: unknown }) => error.details);
      expect(refused).toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
    }
    if (scenario.startsWith("legacy")) {
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'supersedingReviewWakeId'` })
        .where(eq(heartbeatRuns.id, runId));
    }
    const [stopped] = await h.readHeartbeatRunsById(runId);
    expect(stopped.status).toBe("cancelled");
    expect(replacement.requestedAt.getTime()).toBeLessThan(stopped.finishedAt!.getTime());
    await recordRequiredWorkspaceRestoreFailure(db, stopped, { workspaceRestoreFailure: "restore_failed" }, lease, { ownedBySystem: true });
    const [held] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.fingerprint, `native-workspace:${runId}`)));
    expect(held).toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" } } });
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 3_600_000) }).where(eq(heartbeatRuns.id, runId));
    if (afterStop) {
      replacement = await push();
      expect(replacement.requestedAt.getTime()).toBeGreaterThan(stopped.finishedAt!.getTime());
    }
    const runtime = environmentRuntimeService(db);
    const hold = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held.id)))[0];
    for (let i = 1; i <= 6; i++) {
      if (i > 1) await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '0'::jsonb)` })
        .where(eq(issueRecoveryActions.id, held.id));
      await recoverRetainedWorkspace({ db, companyId, issueId, runId, actionId: held.id, environmentRuntime: runtime });
      expect(readSystemRecovery((await hold()).evidence)).toMatchObject({ attempts: i, state: i === 6 ? "exhausted" : "awaiting_evidence",
        failure: { code: "agent_stop_unconfirmed" } });
    }
    await settleUnrecoverableExecutions(db);
    // A linked user's later input is already due on the settlement pass.
    // The later sweep must not issue a second continuation for it.
    const releases = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${runId}`));
    if (afterStop) expect.soft(await releases()).toMatchObject([{ evidence: { freshContinuation: { delivery: "saved_input" } } }]);
    const now = new Date(Date.now() + 21 * 60_000);
    async function refuseAssignment() {
      const [queued] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, invocationSource: "automation",
        runtimeMode: "legacy", status: "queued", contextSnapshot: { issueId, wakeReason: "issue_assigned" } }).returning();
      expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: queued.id,
        expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      return (await h.readHeartbeatRunsById(queued.id))[0];
    }
    if (scenario === "board before refusal") await refuseAssignment();
    if (scenario === "assigned sweep") {
      const refused = await refuseAssignment();
      // Pause the old sweep after it qualifies the source, before it reads saved input.
      // A sweep that declines at eligibility never needs the approval read.
      let assigned!: ReturnType<typeof continueSweepTaskFromSavedWork>;
      let done = false;
      await db.transaction(async tx => {
        await tx.execute(sql`lock table ${issueApprovals} in access exclusive mode`);
        assigned = continueSweepTaskFromSavedWork(db, { companyId, issueId,
          latestRun: { ...refused, settlingUntil: null, operatorStopped: false } }, now).finally(() => { done = true; });
        await expect.poll(async () => done || (await tx.execute(sql`select 1 from pg_stat_activity
          where datname = current_database() and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length > 0,
          { timeout: 10_000 }).toBe(true);
        await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
          .where(eq(agentWakeupRequests.id, replacement.id));
      });
      expect((await assigned)?.kind).not.toBe("continued");
    }
    const candidates = await heldExecutionsAwaitingFreshContinuation(db, now, 10);
    if (scenario.endsWith("withdrawn")) {
      // A worker can already have the run id when a receipt is withdrawn.
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, replacement.id));
      expect.soft((await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery", now })).kind).not.toBe("continued");
    }
    if (scenario === "head unavailable") {
      f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? new Response(null, { status: 404 }) : undefined);
    }
    if (scenario === "withdraw during read") {
      f.setSupplementalProviderFetch(async input => {
        if (!String(input).endsWith("/pulls/418")) return undefined;
        await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
          .where(eq(agentWakeupRequests.id, replacement.id));
        return Response.json(pull());
      });
    }
    const revoke = () => db.update(chatIdentityLinks).set({ status: "revoked", revokedAt: new Date() })
      .where(and(eq(chatIdentityLinks.companyId, companyId), eq(chatIdentityLinks.endpointId, f.endpoint.id)));
    if (scenario === "revoked link") await revoke();
    const outcome = await continueHeldExecutions(db, now);
    if (scenario === "revoked at dispatch") {
      expect(outcome.continued).toBe(1);
      await revoke();
    }
    const workspace = async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId)))[0];
    // Give the obsolete request the first chance at admission, then drain the whole task.
    if (older && older.id !== replacement.id) await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: older.id });
    if (boardId) {
      const rider = (await wakes()).find(w => w.payload?.commentId === boardId && w.id !== older.id)!;
      await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: rider.id });
    }
    for (let i = 0; i < 2; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    const receipts = (await wakes()).filter(w => w.id !== first.id);
    const promoted = receipts.find(w => w.id === replacement.id)!;
    if (scenario === "revoked link" || scenario === "revoked at dispatch") {
      expect(receipts.every(wake => !wake.runId)).toBe(true);
      expect(promoted).toMatchObject({ status: "deferred_issue_execution", error: "authority_automatic_policy" });
      if (scenario === "revoked at dispatch") return;
    }
    if (!board && !afterStop && !["superseded", "two pushes", "legacy single", "out of order", "unacknowledged steering",
      "repeat old head", "push during stop"].includes(scenario)) {
      expect.soft(outcome.continued).toBe(0);
      if (scenario === "withdraw during read") {
        expect(promoted.status).toBe("cancelled");
        expect(receipts.find(w => w.id === older.id)?.status).toBe("deferred_issue_execution");
      }
      expect(receipts.every(w => !w.runId)).toBe(true);
      expect((await hold()).evidence.freshContinuation).toBeUndefined();
      expect((await workspace()).metadata?.remoteWorkspace).toMatchObject({ epoch: 1, writerRunId: runId, dirty: true });
      return;
    }
    expect.soft(candidates.some(row => row.runId === runId)).toBe(!afterStop);
    expect.soft(outcome.continued).toBe(afterStop ? 0 : 1);
    expect.soft((await hold()).outcome).toBe("restored");
    const [settled] = await releases();
    expect.soft(settled?.evidence).toMatchObject({ continuationDelivery: "not_requested",
      freshContinuation: { delivery: "saved_input", isolation: "remote_epoch", stopProof: "unproven_epoch_abandoned" } });
    expect.soft((await workspace()).metadata).toMatchObject({ remoteWorkspace: { epoch: 2, writerRunId: null, dirty: false, location: null },
      remoteWorkspaceAbandonedEpochs: [{ runId, epoch: 1, location }] });
    if (boardId) {
      const followup = receipts.filter(w => w.status === "deferred_issue_execution" && queuedCommentIdsFromWakePayload(w.payload).includes(boardId!));
      expect.soft(followup).toMatchObject([{ requestedByActorType: "user", requestedByActorId: boardAuthor, runId: null }]);
      expect.soft(followup.flatMap(w => queuedCommentIdsFromWakePayload(w.payload))).toEqual([boardId]);
    }
    expect.soft(receipts.filter(w => w.runId).map(w => w.id)).toEqual([replacement.id]);
    if (twoPushes) {
      expect.soft(receipts.find(w => w.id !== replacement.id && w.idempotencyKey?.startsWith("chat-inbound:"))).toMatchObject({
        status: "skipped", runId: null, error: "github_review_superseded",
      });
    }
    expect.soft(promoted.runId).toBeTruthy();
    const actual = receipts.find(w => w.runId);
    expect(actual, "the queue must admit a review").toBeDefined();
    const [next] = await h.readHeartbeatRunsById(actual!.runId!);
    expect.soft(next).toMatchObject({ status: "queued", retryOfRunId: null, wakeupRequestId: replacement.id,
      contextSnapshot: { source: "chat:github", wakeCommentId: replacement.payload!.wakeCommentId } });
    if (scenario === "board release" || scenario === "other board author") {
      expect(next.contextSnapshot?.wakeCommentIds).toEqual([replacement.payload!.wakeCommentId]);
      // Start from the persisted end of the chosen review with capacity still
      // occupied. A new scheduler must be able to promote the board input alone.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runtimeMode: "native", nativeIssueId: issueId })
        .where(eq(heartbeatRuns.id, next.id));
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: next.id, phase: "committed" });
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      const [reply] = (await h.readHeartbeatRunsByCompanyId(companyId)).filter(run => run.id !== next.id && run.status === "queued");
      expect(reply).toMatchObject({ agentId, contextSnapshot: { wakeCommentIds: [boardId], source: "issue.comment" } });
      expect((await wakes()).find(w => w.runId === reply.id)).toMatchObject({ requestedByActorId: boardAuthor });
      return;
    }
    const starts: string[] = [];
    const results: unknown[] = [];
    // Observe actual execution and the first review command, then stop before a model call.
    const worker = heartbeatService(db, { beforeRunAttempt: async id => {
      const [claimed] = await h.readHeartbeatRunsById(id);
      if (claimed.status === "running" && claimed.startedAt) starts.push(id);
      try {
        if (claimed.wakeupRequestId === replacement.id) {
          results.push(await review.execute({ companyId, issueId, agentId, runId: id }, "begin_review", { reviewedCommit: newHead }));
        }
      } finally {
        await heartbeat.cancelRun(id, "End test after the new review begins", { resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" } });
      }
    } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(starts).toEqual([promoted.runId]);
    expect(results).toMatchObject([{ reviewedCommit: newHead }]);
  }, 60_000);
});
