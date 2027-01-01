import { randomUUID } from "node:crypto";
import { inspect } from "node:util";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, onTestFinished, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, companyMemberships, completionContracts, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults,
  workspaceOperations } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { logger } from "../../middleware/logger.js";
import { issueRoutes } from "../../routes/issues.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../services/issue-queued-comment-queue.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../../services/fresh-continuation-fallback.js";
import { recordDeferredChatWakeDecline } from "../../services/durable-chat-wakeup.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { recordRequiredWorkspaceRestoreFailure } from "../../services/legacy-execution-recovery.js";
import { taskInterruptionPresentation } from "../../services/task-interruption-presentation.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../../services/native-runtime/completion-contracts.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { requestTaskRetry } from "../../services/task-retry.js";
import { boardActor, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A newer push arrives while the older review request still waits in the line. The older run then starts in its remote
// environment, its first read is refused, and the system stops it. The newer request must start by itself, once.
// Webhooks, inbound admission, the refusal, the Stop, the release and every recovery pass are the real ones. The remote
// provider is not: its stop receipt, the run's committed cancellation and its saved files are written here.
describeEmbeddedPostgres("a newer push behind a review request that still waits in the line", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  type Form = "the hold stays active" | "the hold is closed at once";
  const OTHER_TEXT = "The migration is ready.";

  type InLine = { pushes: number; files: boolean; comment?: boolean; people?: number; separationFails?: number;
    /** A mention on the pull request waits before the newer pushes. */
    mentionFirst?: boolean;
    /** The older run is still being prepared when the newer request arrives: until then a later one can join that request. */
    joins?: "a later push" | "a mention";
    /** The task is Blocked when a person writes, so the comment reopens it. */
    blocked?: boolean;
    /** Another comment that has no request of its own: an agent's, or a person's that the system brings. */
    other?: "an agent's" | "a person's" };

  async function runningInLine(options: InLine & { plain?: boolean }) {
    const db = h.db;
    resetBacklogContinuationPacingForTests(db);
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    const heartbeat = heartbeatService(db);
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); vi.unstubAllEnvs(); });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    // The agent is busy, so the older request waits in the line. It stays busy: what is admitted later stays queued.
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    f.wakeup.mockImplementation(heartbeat.wakeup);
    let head = "e".repeat(40);
    const pull = () => ({ number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: head }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull()) : undefined);
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId))).orderBy(agentWakeupRequests.requestedAt);
    const pushed = async (action: "opened" | "synchronize", sha: string) => {
      head = sha;
      expect((await f.service.handleWebhook(f.endpoint.publicId, "github", github.signedGitHubWebhookRequest({ event: "pull_request",
        delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: { action, installation: { id: 2468 },
          sender: { id: 42, login: "octocat" }, pull_request: pull(), repository: { id: 97531, full_name: "paperclipai/paperclip",
            name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }))).status).toBe(202);
    };
    const mentioned = async (id: string, threadId?: string) => {
      const thread = makeThread({ channelId: "paperclipai/paperclip",
        id: threadId ?? (await h.readChatConversationsByEndpointId(f.endpoint.id))[0]!.externalThreadId }).thread;
      await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread, trigger: "mention",
        message: makeMessage({ id, text: `@${f.endpoint.botUsername} please check this`, userId: "42", userName: "octocat", mentioned: true }) });
    };
    const arrival = async (send: () => Promise<void>) => {
      const known = new Set((await wakes()).map(wake => wake.id));
      await send();
      await expect.poll(async () => (await wakes()).filter(wake => !known.has(wake.id)), { timeout: 10_000 }).toHaveLength(1);
      const wake = (await wakes()).find(row => !known.has(row.id))!;
      await expect.poll(async () => (await h.readChatActionsById(wake.id))[0]?.status, { timeout: 10_000 }).toBe("processed");
      return wake.id;
    };
    const deliver = (action: "opened" | "synchronize", sha: string) => arrival(() => options.plain
      ? mentioned(action === "opened" ? "42701" : "42702", "github:paperclipai/paperclip:issue:427") : pushed(action, sha));
    const olderId = await deliver("opened", head);
    const older = (await wakes()).find(wake => wake.id === olderId)!;
    const runId = older.runId!;
    expect((await h.readHeartbeatRunsById(runId))[0]).toMatchObject({ status: "queued" });
    const issueId = (await h.readChatConversationsByEndpointId(f.endpoint.id))[0]!.issueId!;
    if (options.joins) {
      // As the claim leaves them: the run has the task, and its mode is not resolved yet.
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), issueId })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      await db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId, executionAgentNameKey: "maya",
        executionLockedAt: new Date() }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    }
    const mentionId = options.mentionFirst ? await arrival(() => mentioned("41801")) : null;
    const pushes: string[] = [];
    for (let i = 0; i < options.pushes; i += 1) {
      // The older run has its runtime by the time something newer already waits. Until then, this push would join that request.
      if (i === 1 || (i === 0 && mentionId)) {
        await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date(), startedAt: new Date(), issueId, nativeIssueId: issueId })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        await db.update(issues).set({ status: "in_progress", executionRunId: runId }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      }
      pushes.push(await deliver("synchronize", String(i + 1).repeat(40)));
    }
    const newestId = pushes.at(-1) ?? null;
    if (options.joins) await arrival(() => options.joins === "a mention" ? mentioned("41802") : pushed("synchronize", "9".repeat(40)));

    // The older request comes to its turn: its run starts in a remote environment.
    const workspaceId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID(), environmentId = randomUUID();
    const remoteCwd = `/sandbox/.paperclip-workspaces/${workspaceId}`;
    const remote = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId, remoteCwd, epoch: 1 };
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" }).returning();
    const runKey = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
    const [source] = await db.select().from(heartbeatRuns).where(runKey);
    await db.insert(environments).values({ id: environmentId, name: `Review ${environmentId}`, driver: "sandbox" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "remote", name: "Review", providerType: "remote", providerRef: remoteCwd,
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId, leaseId, providerLeaseId, remoteCwd }, writerRunId: runId, dirty: true } } });
    const lease = { id: leaseId, companyId, issueId, heartbeatRunId: runId, provider: "fake", providerLeaseId };
    const [leased] = await db.insert(environmentLeases).values({ ...lease, environmentId, executionWorkspaceId: workspaceId, status: "active",
      leasePolicy: "ephemeral", metadata: { remoteCwd, driver: "sandbox" } }).returning();
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, issueId, startedAt: new Date(),
      runtimeModeResolvedAt: new Date(), completionContractId: contract!.id, runnerProfileJson: { ...source!.runnerProfileJson,
        ...(options.files ? { remoteWorkspace: { ...remote, state: "prepared", snapshotId: null } } : {}) } }).where(runKey);
    await db.update(agentWakeupRequests).set({ status: "claimed" }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, olderId)));
    await db.update(issues).set({ executionWorkspaceId: workspaceId, status: "in_progress", executionRunId: runId, checkoutRunId: runId,
      executionAgentNameKey: "maya", executionLockedAt: new Date() }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    // A person writes on the task while the older review runs, so before its stop.
    const commentIds: string[] = [];
    const boardOf = (userId?: string) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = boardActor(companyId, userId); next(); });
      app.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service }));
      app.use(errorHandler);
      return app;
    };
    const board = boardOf();
    if (options.people) await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "second-user", status: "active", membershipRole: "operator" });
    const retry = (idempotencyKey: string = randomUUID()) =>
      request(board).post(`/api/issues/${issueId}/retry`).send({ idempotencyKey, observedRunId: runId });
    if (options.blocked) {
      const set = await request(board).patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Decide." } });
      expect([set.status, set.body.status], set.text).toEqual([200, "blocked"]);
    }
    for (const app of [board, boardOf("second-user")].slice(0, options.people ?? (options.comment ? 1 : 0))) {
      const posted = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Please also check the migration." });
      expect(posted.status).toBe(201);
      const commentId = posted.body.id as string;
      commentIds.push(commentId);
      const carries = (wake: typeof agentWakeupRequests.$inferSelect) => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId);
      await expect.poll(async () => (await wakes()).filter(wake => wake.status === "deferred_issue_execution" && carries(wake)),
        { timeout: 10_000 }).toHaveLength(1);
    }
    const otherId = randomUUID();
    if (options.other) {
      const commentId = otherId, agent = options.other === "an agent's";
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, body: OTHER_TEXT,
        ...(agent ? { authorType: "agent", authorAgentId: f.replacementAgentId } : { authorType: "user", authorUserId: "second-user" }) });
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: agent ? "agent" : "system", requestedByActorId: agent ? f.replacementAgentId : "test",
        payload: { issueId, commentId, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeReason: "issue_commented", source: "issue.comment" } });
    }
    // The database refuses, for the first times, to give a joined comment its own saved request back.
    if (options.separationFails) {
      await db.execute(sql.raw(`create sequence separation_tries`));
      await db.execute(sql.raw(`create function refuse_separation() returns trigger language plpgsql as $$ begin
        if nextval('separation_tries') <= ${options.separationFails} then raise exception 'refused with %', new.payload; end if; return new; end $$`));
      await db.execute(sql.raw(`create trigger refuse_separation before update on agent_wakeup_requests for each row
        when (old.company_id = '${companyId}' and old.status = 'coalesced' and new.status = 'deferred_issue_execution') execute function refuse_separation()`));
      onTestFinished(async () => {
        await db.execute(sql.raw(`drop trigger refuse_separation on agent_wakeup_requests`));
        await db.execute(sql.raw(`drop function refuse_separation`));
        await db.execute(sql.raw(`drop sequence separation_tries`));
      });
    }
    const started = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.issueId, issueId)))).filter(run => run.id !== runId);
    return { db, f, companyId, agentId, heartbeat, busy, olderId, runId, runKey, pushes, newestId, mentionId, issueId, workspaceId, leaseId,
      providerLeaseId, remoteCwd, remote, contract, source, lease, leased, commentIds, otherId, board, retry, wakes, started };
  }

  async function supersededInLine(options: InLine & { form: Form; closed?: "done" | "cancelled" }) {
    const { db, f, companyId, agentId, heartbeat, busy, runId, pushes, newestId, mentionId, issueId, workspaceId, leaseId, providerLeaseId,
      remoteCwd, remote, contract, source, lease, leased, commentIds, board, retry, wakes, started } = await runningInLine(options);
    /** The finalizer accepts and commits the cancellation. It gives the task no new direction. */
    const cancellationResult = async () => (await db.insert(nativeRunResults).values({ companyId, issueId, runId,
      completionContractId: contract!.id, serverFingerprint: runId, schemaStatus: "accepted", canonicalSha256: randomUUID(),
      resultJson: { terminal: { runTerminalState: "cancelled", turnTerminalState: "cancelled" } } }).returning())[0]!.id;
    const accepted = options.form === "the hold stays active" ? await cancellationResult() : null;
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: accepted ? "workspace_finalizing" : "observed", resultId: accepted });

    // Its first read is refused, and the system stops it.
    const stop = (id: string) => heartbeat.cancelRun(id, "A replacement GitHub review is queued for the current head",
      { expectedStatus: "running", errorCode: "github_review_superseded", suppressImmediateRecovery: true });
    const review = githubChatReviewService(db, f.providerFetch, stop);
    if (newestId) await expect(review.execute({ companyId, issueId, agentId, runId }, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    else await stop(runId);
    const [stopped] = await h.readHeartbeatRunsById(runId);
    expect(stopped).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    if (options.files) await recordRequiredWorkspaceRestoreFailure(db, stopped!, { workspaceRestoreFailure: "restore_failed" }, leased!);
    // Somebody closes the task at once, before any recovery pass.
    if (options.closed) expect((await request(board).patch(`/api/issues/${issueId}`).send({ status: options.closed })).status).toBe(200);
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const continuation = async () => (await holds()).find(row => row.fingerprint === `native-continuation:${runId}`);
    // The recovery pass runs within seconds, before or after the finalizer commits.
    await settleUnrecoverableExecutions(db);
    if (!options.closed) expect((await continuation())?.status).toBe(accepted ? "active" : "resolved");
    await db.update(nativeRunFinalizations).set({ phase: "committed", resultId: accepted ?? await cancellationResult(), leaseOwner: null })
      .where(eq(nativeRunFinalizations.runId, runId));
    const pass = async (now = new Date()) => {
      await settleUnrecoverableExecutions(db, now);
      await continueHeldExecutions(db, now);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    };
    await pass();
    // The old environment has no stop receipt yet: nothing starts beside it.
    expect(await started()).toEqual([]);

    const resume = async (controllers = [heartbeat]) => {
      const [run] = await h.readHeartbeatRunsById(runId);
      await Promise.all(controllers.map(controller => controller.resumeRemoteStopComments(run!)));
    };
    const environmentStops = async (controllers?: Array<typeof heartbeat>) => {
      await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(), metadata: { remoteCwd,
        driver: "sandbox", remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId, state: "destroyed" }) } })
        .where(eq(environmentLeases.id, leaseId));
      await resume(controllers);
    };
    /** Recovery has saved the files that the old run left. */
    const filesSaved = async () => {
      const snapshotId = randomUUID(), sha256 = "c".repeat(64);
      const files = (await holds()).find(row => row.fingerprint === `native-workspace:${runId}`)!;
      expect(files).toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" } } });
      await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(), sourceRunId: runId, generation: 1, epoch: 1, status: "committed", sha256 });
      await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1,
        snapshotId, source: { kind: "empty" }, location: null, writerRunId: null, dirty: false } } }).where(eq(executionWorkspaces.id, workspaceId));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...source!.runnerProfileJson,
        remoteWorkspace: { ...remote, state: "saved", snapshotId } } }).where(eq(heartbeatRuns.id, runId));
      const [saved] = await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
        phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(), metadata: { recoveryActionId: files.id, leaseId,
          providerLeaseId, snapshotId, generation: 1, sha256, storage: "remote_workspace", epoch: 1 } }).returning();
      await db.update(issueRecoveryActions).set({ evidence: { ...files.evidence, systemRecovery: { ...createSystemRecovery(runId),
        state: "complete", phase: "reconcile_effects", attempts: 1, preservationOperationIds: [saved!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1,
        attemptLimit: 6, retryable: true, requestIds: [] } } }).where(eq(issueRecoveryActions.id, files.id));
      await resume();
    };
    return { companyId, agentId, runId, busyRunId: busy!.id, db, heartbeat, board, retry, commentId: commentIds[0] ?? null, commentIds, issueId, newestId, mentionId, pushes, started, wakes, holds, pass, environmentStops, filesSaved,
      task: async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!,
      blockedChanges: async () => (await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
        eq(activityLog.action, "issue.updated")))).filter(row => row.details?.status === "blocked") };
  }

  it.each((["the hold is closed at once", "the hold stays active"] as const).flatMap(form => [
    { form, pushes: 1, files: true }, { form, pushes: 2, files: true }, { form, pushes: 1, files: false },
  ]))("starts the newest parked request by itself, once ($form, newer pushes: $pushes, files to save: $files)", async options => {
    const f = await supersededInLine(options);
    await f.environmentStops();
    await f.pass();
    if (options.files) {
      // Stopped, but its files are still being saved: they keep their hold, and nothing starts on their workspace.
      expect(await f.started()).toEqual([]);
      await f.filesSaved();
      await f.pass();
    }
    await f.pass();
    expect((await f.started()).map(run => [run.wakeupRequestId, run.status])).toEqual([[f.newestId, "queued"]]);
    expect((await f.task()).status).not.toBe("blocked");
    expect(await f.blockedChanges()).toEqual([]);
    expect((await f.holds()).filter(row => ["active", "escalated"].includes(row.status))).toEqual([]);
  }, 60_000);

  /** The runs that carry this comment as input. */
  const carrying = async (f: Awaited<ReturnType<typeof supersededInLine>>) => (await f.started())
    .filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.commentId!));

  it.each((["the hold is closed at once", "the hold stays active"] as const).flatMap(form => [
    { form, pushes: 0, files: false }, { form, pushes: 1, files: false }, { form, pushes: 1, files: true }]))(
    "delivers a person's comment from before the stop exactly once, in a run that starts by itself ($form, newer pushes: $pushes, files to save: $files)", async options => {
    const f = await supersededInLine({ ...options, comment: true });
    await f.environmentStops();
    if (options.files) await f.filesSaved();
    await f.pass();
    if (options.pushes) {
      // The newest review starts first, with its own message only. The comment waits for its turn, and then starts.
      const [review, ...others] = await f.started();
      expect(others).toEqual([]);
      expect(review).toMatchObject({ wakeupRequestId: f.newestId, status: "queued" });
      expect(await carrying(f)).toEqual([]);
      await f.heartbeat.cancelRun(review!.id);
      await f.pass();
    }
    const [delivery, ...again] = await carrying(f);
    expect(again).toEqual([]);
    expect(delivery).toMatchObject({ status: "queued", contextSnapshot: { source: "issue.comment", wakeCommentIds: [f.commentId] } });
    await f.heartbeat.cancelRun(delivery!.id);
    await f.pass();
    expect((await carrying(f)).map(run => run.id)).toEqual([delivery!.id]);
    expect((await f.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  }, 60_000);

  const minute = (minutes: number) => new Date(Date.now() + minutes * 60_000);
  const TEXT = "The older review's end could not be confirmed. Retry starts the newest one as soon as it is.";

  it.each(["the hold is closed at once", "the hold stays active"] as const)(
    "hands the hold to the board after 30 minutes without proof, and clears it when the proof comes later (%s)", async form => {
    const f = await supersededInLine({ form, pushes: 1, files: false });
    await f.pass(minute(29));
    expect((await f.holds()).map(row => row.ownerType)).toEqual(["system"]);
    await f.pass(minute(31));
    await f.pass(minute(32));
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "board", nextAction: TEXT })]);
    const page = await request(f.board).get(`/api/issues/${f.issueId}/recovery-actions`);
    expect(page.body.active).toMatchObject({ ownerType: "board", nextAction: TEXT });
    // The task's page reads the clock itself.
    vi.useFakeTimers({ toFake: ["Date"], now: minute(32) });
    const shown = await taskInterruptionPresentation(f.db, await f.task()).finally(() => vi.useRealTimers());
    expect(shown).toMatchObject({ state: "failed", canRetry: true });
    expect((await f.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")))).map(row => row.details?.reason)).toEqual(["recovery_time_bound"]);
    // The hold is handed on, not cleared: nothing starts beside a Runner that may still be alive.
    expect(await f.started()).toEqual([]);
    await f.environmentStops();
    await f.pass(minute(40));
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "resolved", outcome: "cancelled", ownerType: "system" })]);
    expect((await f.started()).map(run => [run.wakeupRequestId, run.status])).toEqual([[f.newestId, "queued"]]);
    expect(await f.blockedChanges()).toEqual([]);
  }, 60_000);

  it.each(["the hold is closed at once", "the hold stays active"] as const)(
    "control: a stopped review with files to save never reaches the board, its workspace is given up and the newest review starts (%s)", async form => {
    const f = await supersededInLine({ form, pushes: 1, files: true });
    for (const at of [5, 12, 31, 32]) await f.pass(minute(at));
    expect((await f.started()).map(run => [run.wakeupRequestId, run.status])).toEqual([[f.newestId, "queued"]]);
    expect((await f.holds()).filter(row => row.status !== "resolved")).toEqual([]);
  }, 60_000);

  it("control: a new comment on a hold that the board has starts nothing before the proof, and is delivered once after it", async () => {
    const f = await supersededInLine({ form: "the hold stays active", pushes: 1, files: false });
    await f.pass(minute(31));
    const posted = await request(f.board).post(`/api/issues/${f.issueId}/comments`).send({ body: "Is this still running?" });
    await f.pass(minute(36));
    expect(await f.started()).toEqual([]);
    await f.environmentStops();
    await f.pass(minute(40));
    const [review, ...others] = await f.started();
    expect(others).toEqual([]);
    expect(review).toMatchObject({ wakeupRequestId: f.newestId, status: "queued" });
    await f.heartbeat.cancelRun(review!.id);
    await f.pass(minute(41));
    expect((await f.started()).filter(run => run.id !== review!.id).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[posted.body.id]]);
  }, 60_000);

  it.each((["the hold is closed at once", "the hold stays active"] as const).flatMap(form => [5, 35].map(at => ({ form, at }))))(
    "saves a Retry at minute $at without proof, starts nothing beside the old Runner, and starts the newest review once on the proof ($form)", async ({ form, at }) => {
    const f = await supersededInLine({ form, pushes: 1, files: false });
    if (at > 30) await f.pass(minute(31));
    const clicked = await f.retry();
    expect([clicked.status, clicked.body.accepted]).toEqual([202, true]);
    const retry = async () => (await f.wakes()).find(wake => wake.id === clicked.body.requestId)!;
    await f.pass(minute(at + 1));
    await f.pass(minute(39));
    expect(await f.started()).toEqual([]);
    expect(await retry()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "board", nextAction: TEXT })]);
    // A second click joins the first.
    expect((await f.retry()).body).toMatchObject({ accepted: true, requestId: clicked.body.requestId });
    await f.environmentStops();
    await f.pass(minute(40));
    const [review, ...others] = await f.started();
    expect(others).toEqual([]);
    expect(review).toMatchObject({ wakeupRequestId: f.newestId, status: "queued" });
    expect(await retry()).toMatchObject({ status: "coalesced", runId: review!.id });
    expect((await f.holds()).filter(row => ["active", "escalated"].includes(row.status))).toEqual([]);
  }, 60_000);

  type Fixture = Awaited<ReturnType<typeof supersededInLine>>;
  const FORMS = ["the hold is closed at once", "the hold stays active"] as const;
  const SAVED = { comment: { pushes: 0, files: false, comment: true }, review: { pushes: 1, files: false }, "review, files to save": { pushes: 1, files: true } };
  type Saved = keyof typeof SAVED;

  /** The task's own route, as the board and as an agent use it. */
  async function setStatus(f: Fixture, status: string, by: "board" | "agent" = "board") {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "agent", agentId: f.agentId, companyId: f.companyId, runId: f.busyRunId, source: "agent_jwt" }; next(); });
    app.use("/api", issueRoutes(f.db, h.createStorageService().storage, {}));
    app.use(errorHandler);
    const set = await request(by === "board" ? f.board : app).patch(`/api/issues/${f.issueId}`).send(status === "blocked"
      ? { status, unblockDescriptor: { owner: by === "board" ? "board" : { agentId: f.agentId },
        action: "Decide whether this review is still wanted." } } : { status });
    expect([set.status, set.body.status], set.text).toEqual([200, status]);
  }
  /** An earlier release set Blocked itself, and wrote with its hold which change of the status was its own. */
  async function releaseBlocked(f: Fixture) {
    const [task] = await f.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date() }).where(eq(issues.id, f.issueId)).returning();
    const hold = (await f.holds()).find(row => row.fingerprint === `native-continuation:${f.runId}`)!;
    await f.db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence,
      nativeFailureBlock: { runId: f.runId, statusVersion: task!.statusVersion } } }).where(eq(issueRecoveryActions.id, hold.id));
  }
  async function stopIsProven(f: Fixture, files = false) {
    await f.environmentStops();
    if (files) await f.filesSaved();
    for (let i = 0; i < 3; i += 1) await f.pass();
  }
  const openHolds = async (f: Fixture) => (await f.holds()).filter(row => ["active", "escalated"].includes(row.status)
    || (row.evidence.automaticRecovery as { replay?: string } | undefined)?.replay === "blocked");
  const saved = async (f: Fixture) => (await f.wakes()).filter(wake => wake.status === "deferred_issue_execution");
  const startedIds = async (f: Fixture) => (await f.started()).map(run => run.wakeupRequestId);
  const statusOf = async (f: Fixture) => { const { status, statusVersion } = await f.task(); return { status, statusVersion }; };

  it.each(FORMS.flatMap(form => [...(Object.keys(SAVED) as Saved[]).map(input => ({ form, by: "board" as const, input })),
    { form, by: "agent" as const, input: "comment" as const }]))(
    "keeps a block that the $by sets while the old Runner is still stopping, and starts nothing until it is lifted ($form, saved: $input)", async ({ form, by, input }) => {
    const f = await supersededInLine({ form, ...SAVED[input] });
    await setStatus(f, "blocked", by);
    const asSet = await statusOf(f);
    await stopIsProven(f, SAVED[input].files);
    expect(await statusOf(f)).toEqual(asSet);
    expect(await startedIds(f)).toEqual([]);
    // Saved files keep their own hold until the task goes on.
    if (!SAVED[input].files) expect(await openHolds(f)).toEqual([]);
    expect(await saved(f)).toHaveLength(1);
    // Whoever lifts the block lets the saved input go, once.
    await setStatus(f, "todo");
    const order: Array<string | null> = [];
    for (let turn = 0; turn < 4; turn += 1) {
      await f.pass();
      const live = (await f.started()).filter(run => run.status === "queued");
      if (!live.length) break;
      expect(live).toHaveLength(1);
      order.push(live[0]!.wakeupRequestId);
      await f.heartbeat.cancelRun(live[0]!.id);
    }
    expect(await saved(f)).toEqual([]);
    if (input === "comment") expect(await carrying(f)).toHaveLength(1);
    else expect(order.filter(id => id === f.newestId)).toHaveLength(1);
  }, 60_000);

  it.each([{ form: FORMS[0], input: "comment" }, { form: FORMS[1], input: "comment" }, { form: FORMS[1], input: "review" }] as const)(
    "undoes the block that the release itself set, and starts the saved input ($form, saved: $input)", async ({ form, input }) => {
    const f = await supersededInLine({ form, ...SAVED[input] });
    await releaseBlocked(f);
    await stopIsProven(f);
    expect((await f.task()).status).toBe("todo");
    const [run, ...others] = await f.started();
    expect(others).toEqual([]);
    if (input === "comment") expect(run).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.commentId] } });
    else expect(run).toMatchObject({ status: "queued", wakeupRequestId: f.newestId });
  }, 60_000);

  it("keeps a block that the board sets again after it lifted the one of the release", async () => {
    const f = await supersededInLine({ form: "the hold is closed at once", ...SAVED.comment });
    await releaseBlocked(f);
    await setStatus(f, "todo");
    const before = (await f.started()).length;
    await setStatus(f, "blocked");
    const asSet = await statusOf(f);
    await stopIsProven(f);
    expect(await statusOf(f)).toEqual(asSet);
    expect(await startedIds(f)).toHaveLength(before);
  }, 60_000);

  it.each((["done", "cancelled"] as const).flatMap(status => [{ form: FORMS[0], status, input: "comment" as const },
    { form: FORMS[1], status, input: "review" as const }]))(
    "keeps a person's '$status' from while the old Runner is still stopping ($form, saved: $input)", async ({ form, status, input }) => {
    const f = await supersededInLine({ form, ...SAVED[input] });
    await setStatus(f, status);
    const asSet = await statusOf(f);
    await stopIsProven(f);
    expect(await statusOf(f)).toEqual(asSet);
    expect(await startedIds(f)).toEqual([]);
  }, 60_000);

  it.each(["board", "release"] as const)("two controllers read the proof at the same time: one answer (block set by the %s)", async by => {
    const f = await supersededInLine({ form: "the hold stays active", ...SAVED.comment });
    if (by === "board") await setStatus(f, "blocked"); else await releaseBlocked(f);
    const other = heartbeatService(f.db);
    onTestFinished(async () => { await other.drainActiveRunExecutions(); });
    await f.environmentStops([f.heartbeat, other]);
    await Promise.all([f.heartbeat, other].map(controller => controller.resumeDeferredExecutionReceipts({ companyId: f.companyId })));
    await f.pass();
    expect((await f.task()).status).toBe(by === "board" ? "blocked" : "todo");
    expect(await startedIds(f)).toHaveLength(by === "board" ? 0 : 1);
    expect((await f.db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_settled")))).filter(row => row.details?.reason === "superseded_review_stopped")).toHaveLength(1);
  }, 60_000);

  it.each(FORMS)("hands a stop that is never proven to the board also on a task that a person blocked, and keeps the block (%s)", async form => {
    const f = await supersededInLine({ form, ...SAVED.review });
    await setStatus(f, "blocked");
    const asSet = await statusOf(f);
    for (const at of [29, 31, 32, 60]) await f.pass(minute(at));
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "board", nextAction: TEXT })]);
    expect(await statusOf(f)).toEqual(asSet);
    expect(await startedIds(f)).toEqual([]);
  }, 60_000);

  it("keeps a person's block when the files of the old Runner are never saved, and starts the newest review when it is lifted", async () => {
    const f = await supersededInLine({ form: "the hold stays active", ...SAVED["review, files to save"] });
    await setStatus(f, "blocked");
    const asSet = await statusOf(f);
    for (const at of [5, 12, 31, 32]) await f.pass(minute(at));
    expect(await statusOf(f)).toEqual(asSet);
    expect(await startedIds(f)).toEqual([]);
    await setStatus(f, "todo");
    // A hold that was left to a person is read again after an hour.
    for (const at of [33, 100, 101]) await f.pass(minute(at));
    expect(await startedIds(f)).toEqual([f.newestId]);
  }, 60_000);

  it.each([{ form: FORMS[0], ask: "Retry" }, { form: FORMS[1], ask: "comment" }] as const)(
    "control: a person's $ask after the block is a new request, and starts work once the stop is proven ($form)", async ({ form, ask }) => {
    const f = await supersededInLine({ form, ...SAVED.review });
    await setStatus(f, "blocked");
    const asked = ask === "Retry" ? await f.retry()
      : await request(f.board).post(`/api/issues/${f.issueId}/comments`).send({ body: "Go on, please." });
    expect(asked.status, asked.text).toBe(ask === "Retry" ? 202 : 201);
    expect(await startedIds(f)).toEqual([]);
    await stopIsProven(f);
    const [run, ...others] = await f.started();
    expect(others).toEqual([]);
    expect(run).toMatchObject({ status: "queued" });
  }, 60_000);

  // A click before the block, then the block, then perhaps another click. Only a click made after it is a newer request.
  it.each(FORMS.flatMap(form => [
    { form, again: "nothing" }, { form, again: "the same key" }, { form, again: "a new key" },
    { form, again: "a new key, after the proof" }, { form, again: "two new keys" }, { form, again: "the system's own Retry" },
  ] as const))("a Retry from before the block waits behind it, and only a new click lets the newest review go, once ($form, then: $again)", async ({ form, again }) => {
    const f = await supersededInLine({ form, ...SAVED.review });
    const key = randomUUID();
    const first = await f.retry(key);
    expect([first.status, first.body.accepted], first.text).toEqual([202, true]);
    await setStatus(f, "blocked");
    const click = async (idempotencyKey?: string) => {
      const clicked = await f.retry(idempotencyKey);
      expect([clicked.status, clicked.body.accepted, clicked.body.requestId], clicked.text).toEqual([202, true, first.body.requestId]);
    };
    if (again === "the same key") await click(key);
    if (again === "a new key") await click();
    if (again === "the system's own Retry") {
      const { requestedByActorId } = (await f.wakes()).find(wake => wake.id === first.body.requestId)!;
      expect(await requestTaskRetry({ db: f.db, companyId: f.companyId, issueId: f.issueId, actorId: requestedByActorId!, actorSource: "session",
        initiatedBy: "restart_recovery", observedRunId: f.runId, idempotencyKey: randomUUID() }))
        .toMatchObject({ accepted: true, requestId: first.body.requestId });
    }
    if (again === "two new keys") await Promise.all([click(), click()]);
    expect(await startedIds(f)).toEqual([]);
    await stopIsProven(f);
    if (again === "a new key, after the proof") {
      expect(await startedIds(f)).toEqual([]);
      await click();
      for (let i = 0; i < 3; i += 1) await f.pass();
    }
    const goes = again.includes("new key");
    expect(await startedIds(f)).toEqual(goes ? [f.newestId] : []);
    expect((await f.wakes()).find(wake => wake.id === first.body.requestId)).toMatchObject(goes
      ? { status: "coalesced", runId: (await f.started())[0]!.id } : { status: "deferred_issue_execution", runId: null });
    if (!goes) return expect((await f.task()).status).toBe("blocked");
    // That run is the answer to every click: nothing starts after it.
    await f.heartbeat.cancelRun((await f.started())[0]!.id);
    await f.pass();
    expect(await startedIds(f)).toEqual([f.newestId]);
  }, 60_000);

  it("two clicks from before the block both wait behind it", async () => {
    const f = await supersededInLine({ form: FORMS[1], ...SAVED.review });
    expect((await f.retry()).status).toBe(202);
    expect((await f.retry()).status).toBe(202);
    await setStatus(f, "blocked");
    const asSet = await statusOf(f);
    await stopIsProven(f);
    expect(await statusOf(f)).toEqual(asSet);
    expect(await startedIds(f)).toEqual([]);
  }, 60_000);

  it("a second comment after the block is a new request also when it joins the saved one from before it", async () => {
    const f = await supersededInLine({ form: FORMS[1], ...SAVED.comment });
    await setStatus(f, "blocked");
    const posted = await request(f.board).post(`/api/issues/${f.issueId}/comments`).send({ body: "Go on, please." });
    expect(posted.status, posted.text).toBe(201);
    expect(await startedIds(f)).toEqual([]);
    await stopIsProven(f);
    const runs = await f.started();
    expect(runs).toHaveLength(1);
    expect((runs[0]!.contextSnapshot?.wakeCommentIds as string[]).toSorted()).toEqual([f.commentId!, posted.body.id].toSorted());
  }, 60_000);

  /** The older run is committed and the task is released without a Stop. Only the saved timestamps stand in for elapsed time. */
  async function olderEnds(f: Awaited<ReturnType<typeof runningInLine>>, status: "backlog" | "done") {
    const { db, companyId, olderId, runId, runKey, newestId, issueId, leaseId, contract } = f, now = new Date();
    const key = (id: string) => and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: now }).where(runKey);
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: now }).where(key(olderId));
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: now })
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseId)));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract!.id,
      serverFingerprint: runId, schemaStatus: "accepted", canonicalSha256: randomUUID(),
      resultJson: { terminal: { runTerminalState: "succeeded", turnTerminalState: "completed" } } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId: result!.id });
    await db.update(issues).set({ status, completedAt: status === "done" ? now : null, executionRunId: null,
      checkoutRunId: null, executionAgentNameKey: null, executionLockedAt: null })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    await db.update(agentWakeupRequests).set({ createdAt: minute(status === "done" ? -61 : -1872) }).where(key(newestId!));
  }

  // The first review finishes normally. Its successor waits with the comments that arrived during the run.
  // A mention on the same provider is a plain chat message, not an automatic review. It closes in the same way.
  type CloseCase = { status: "backlog" | "done"; input: string; people: number; plain?: boolean; separationFails?: number;
    blocked?: boolean; other?: InLine["other"]; joins?: InLine["joins"]; servers?: number; taken?: boolean; staysInBacklog?: boolean };
  it.each([...(["backlog", "done"] as const).flatMap<CloseCase>(status => [
    { status, input: "a person", people: 1 },
    { status, input: "a person whose comment reopened the task", people: 1, blocked: true },
    { status, input: "two people and an agent", people: 2, other: "an agent's" },
    { status, input: "two people, two servers", people: 2, servers: 2 },
    { status, input: "a refused return", people: 2, separationFails: status === "done" ? 2 : 1 },
    { status, input: "two people, one of them already answered", people: 2, taken: true },
    { status, input: "a person, and a comment that the system brought", people: 1, other: "a person's" },
    { status, input: "only a comment that the system brought", people: 0, other: "a person's" },
    { status, input: "an agent only", people: 0, other: "an agent's" },
    { status, input: "a later push that joined it", people: 0, joins: "a later push" },
    { status, input: "a mention that joined it", people: 0, joins: "a mention" },
    { status, input: "a plain message", people: 0, plain: true },
    { status, input: "a plain message with two people", people: 2, plain: true },
    { status, input: "no comments", people: 0 },
  ]), { status: "backlog", input: "a person, and the task stays there", people: 1, staysInBacklog: true } satisfies CloseCase,
  ])("after a normal finish closes the waiting request on $status: $input", async (options: CloseCase) => {
    const { status, people } = options;
    const warn = vi.spyOn(logger, "warn");
    onTestFinished(() => warn.mockRestore());
    const f = await runningInLine({ ...options, pushes: 1, files: false });
    const { db, companyId, heartbeat, newestId, issueId, commentIds, wakes, started } = f;
    // The system brings a person's comment without a request of its author. Only the newer request carries it.
    const brought = options.other === "a person's" ? [f.otherId] : [];
    const servers = [heartbeat, ...Array.from({ length: (options.servers ?? 1) - 1 }, () => heartbeatService(db))];
    onTestFinished(async () => { for (const server of servers.slice(1)) await server.drainActiveRunExecutions(); });
    const key = (id: string) => and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id));
    const waiting = async () => (await wakes()).find(wake => wake.id === newestId)!;
    const joined = async () => (await wakes()).filter(wake => wake.payload?.coalescedIntoWakeupRequestId === newestId
      && !wake.idempotencyKey?.startsWith("chat-inbound:"));
    const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const sweep = () => Promise.all(servers.map(server => server.resumeDeferredExecutionReceipts({ companyId })));
    const due = () => db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload},
      '{chatResume,nextAttemptAt}', to_jsonb(${minute(-1).toISOString()}::text))` }).where(key(newestId!));
    const before = queuedCommentIdsFromWakePayload((await waiting()).payload);
    expect(commentIds).toHaveLength(people);
    expect(before).toHaveLength(1 + people + (options.other ? 1 : 0) + (options.joins ? 1 : 0));
    expect((await joined()).map(row => row.payload!.commentId).toSorted()).toEqual(commentIds.toSorted());
    expect((await joined()).map(row => row.reason)).toEqual(commentIds.map(() => options.blocked ? "issue_reopened_via_comment" : "issue_commented"));
    // As a Steer leaves it: the running turn took the comment, so it is off the request's list. Its receipt still names the request.
    const taken = options.taken ? [commentIds[0]!] : [], owed = commentIds.filter(id => !taken.includes(id));
    if (taken.length) await db.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload((await waiting()).payload,
      before.filter(id => !taken.includes(id))) }).where(key(newestId!));
    const retained = before.filter(id => ![...commentIds, ...brought].includes(id));
    const receipts = (await joined()).filter(row => owed.includes(row.payload!.commentId as string));

    await olderEnds(f, status);
    const close = async () => {
      if (status === "backlog") for (let attempts = 1; attempts <= 5; attempts++) {
        await sweep();
        expect(await waiting()).toMatchObject({ status: "deferred_issue_execution", error: "task_backlog",
          payload: { chatResume: { attempts } } });
        await due();
      }
      await sweep();
    };
    await close();
    if (options.separationFails) {
      expect(await waiting()).toMatchObject({ status: "deferred_issue_execution", error: "review_comments_not_separated",
        payload: { chatResume: { attempts: 1 } } });
      expect(await joined()).toEqual(receipts);
      if (status === "done") {
        // A notice that names the request tries it before the saved time, and is refused as well. That uses up no step.
        const { chatResume } = (await waiting()).payload!;
        await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: newestId! });
        expect(Number((await db.execute<{ last_value: string }>(sql`select last_value from separation_tries`))[0]!.last_value)).toBe(2);
        expect(await waiting()).toMatchObject({ status: "deferred_issue_execution", error: "review_comments_not_separated", payload: { chatResume } });
        expect(await joined()).toEqual(receipts);
      }
      await due();
      await close();
    }
    const closed = await waiting();
    expect(closed).toMatchObject({ status: "skipped", runId: null, error: status === "done" ? "task_closed" : "retry_exhausted:task_backlog" });
    // A second server that looks at the same time can already start the first comment that came back. One server can't.
    const early = await started();
    expect(early.length).toBeLessThan(servers.length);
    expect.soft(queuedCommentIdsFromWakePayload(closed.payload).toSorted()).toEqual(retained.toSorted());
    expect.soft((await joined()).map(row => row.payload!.commentId)).toEqual(taken);
    // No warning has what somebody wrote.
    expect.soft(warn.mock.calls.map(call => inspect(call, { depth: 12 })).filter(text => text.includes(OTHER_TEXT))).toEqual([]);
    const returned = (await wakes()).filter(wake => receipts.some(row => row.id === wake.id));
    expect.soft(returned).toHaveLength(owed.length);
    for (const row of returned) {
      const original = receipts.find(receipt => receipt.id === row.id)!;
      const run = early.find(({ wakeupRequestId }) => wakeupRequestId === row.id);
      expect.soft(row).toMatchObject({ ...(run ? { runId: run.id } : { status: "deferred_issue_execution", runId: null, finishedAt: null }),
        requestedAt: original.requestedAt, requestedByActorId: original.requestedByActorId });
      expect.soft(queuedCommentIdsFromWakePayload(row.payload)).toEqual([original.payload!.commentId]);
    }
    // The comment that the system brought has a request now as well: its author's, from the time it was written.
    const [written] = await db.select({ at: issueComments.createdAt }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.id, f.otherId)));
    const made = (await wakes()).filter(wake => wake.id !== newestId && queuedCommentIdsFromWakePayload(wake.payload).includes(f.otherId));
    expect.soft(made).toEqual(brought.map(() => expect.objectContaining({ reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "second-user",
      requestedAt: written?.at })));
    // Backlog returns to Todo before the next sweep, or not at all: a comment that never joined gets its run there as well.
    // A done task gets no intervention.
    if (status === "backlog" && !options.staysInBacklog) await db.update(issues).set({ status: "todo" }).where(task);
    // Release each admitted turn so the next sweep can expose a second delivery as well as a missing one.
    for (let turn = 0; turn <= owed.length + brought.length; turn++) {
      await sweep();
      const queued = (await started()).filter(run => run.status === "queued");
      if (!queued.length) break;
      expect(queued).toHaveLength(1);
      await heartbeat.cancelRun(queued[0]!.id, "Release this turn", { suppressImmediateRecovery: true });
    }
    const runs = await started();
    expect(runs.flatMap(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? []).toSorted()).toEqual([...owed, ...brought].toSorted());
    expect(runs).toHaveLength(owed.length + brought.length);
    expect(runs.map(run => run.wakeupRequestId).toSorted()).toEqual([...receipts, ...made].map(row => row.id).toSorted());
    expect((await wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  }, 90_000);

  it.each(["a run has had it", "another request of its author carries it"])("makes no second request for a comment that the system brought when %s", async other => {
    const f = await runningInLine({ pushes: 1, files: false, other: "a person's" });
    const { db, companyId, agentId, issueId, otherId } = f, at = new Date();
    const contextSnapshot = { issueId, taskId: issueId, wakeCommentId: otherId, wakeCommentIds: [otherId], source: "issue.comment", wakeReason: "issue_commented" };
    if (other === "a run has had it") await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", startedAt: at, finishedAt: at, contextSnapshot });
    else await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "second-user", payload: { issueId, commentId: otherId, mutation: "comment", _paperclipWakeContext: contextSnapshot } });
    await olderEnds(f, "done");
    const known = (await f.wakes()).map(wake => wake.id);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    expect((await f.wakes()).find(wake => wake.id === f.newestId)).toMatchObject({ status: "skipped", error: "task_closed" });
    expect((await f.wakes()).map(wake => wake.id)).toEqual(known);
  }, 60_000);

  // The comments ride with the newer review's saved request. A closed task closes that request, but not what a person wrote.
  it.each([...FORMS.flatMap(form => [1, 2].map(people => ({ form, people, closed: "cancelled" as const }))),
    { form: FORMS[1], people: 2, closed: "done" as const }])(
    "keeps the comments of $people people when the task is $closed before any recovery pass, and delivers each once after Todo ($form)", async ({ form, people, closed }) => {
    const f = await supersededInLine({ form, pushes: 1, files: false, people, closed });
    if (closed === "done") {
      // On a done task a saved review request is closed after an hour.
      await f.db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 61 * 60_000) }).where(eq(agentWakeupRequests.id, f.newestId!));
      await f.pass();
    }
    const asSet = await statusOf(f);
    const review = async () => (await f.wakes()).find(wake => wake.id === f.newestId)!;
    expect(await review()).toMatchObject({ status: "skipped", error: "task_closed" });
    expect((await saved(f)).flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).toSorted()).toEqual(f.commentIds.toSorted());
    await stopIsProven(f);
    expect(await statusOf(f)).toEqual({ ...asSet, status: closed });
    expect(await startedIds(f)).toEqual([]);
    await setStatus(f, "todo");
    for (let turn = 0; turn < 4; turn += 1) {
      await f.pass();
      const live = (await f.started()).filter(run => run.status === "queued");
      if (!live.length) break;
      expect(live).toHaveLength(1);
      await f.heartbeat.cancelRun(live[0]!.id);
    }
    expect((await f.started()).flatMap(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? []).toSorted()).toEqual(f.commentIds.toSorted());
    expect(await review()).toMatchObject({ status: "skipped", runId: null });
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  // The stop is never proven and the old workspace is given up. The newest review starts, and the older of the two newer ones is
  // closed with an agent's comment that joined it. A person's comment that is still joined by then comes back first.
  it.each(FORMS)("starts the newest review when the workspace is given up, and gives back what a person wrote to the one it replaces (%s)", async form => {
    const f = await supersededInLine({ form, pushes: 2, files: true, people: 1, other: "an agent's", separationFails: 1 });
    const replaced = async () => (await f.wakes()).find(wake => wake.id === f.pushes[0])!;
    expect((await f.wakes()).filter(wake => wake.payload?.coalescedIntoWakeupRequestId === f.pushes[0]).map(wake => wake.payload!.commentId)).toEqual(f.commentIds);
    for (const at of [5, 12, 31, 32]) await f.pass(minute(at));
    expect(await startedIds(f)).toEqual([f.newestId]);
    expect(await replaced()).toMatchObject({ status: "skipped", error: "github_review_superseded", runId: null });
    expect(await openHolds(f)).toEqual([]);
    expect(await deliveredComments(f)).toEqual(f.commentIds);
  }, 60_000);

  // The comment joined a mention that already waited when the newer push came. The mention closes with the task, the comment does not.
  it.each(FORMS.flatMap(form => (["cancelled", "done"] as const).map(closed => ({ form, closed }))))(
    "keeps a comment that joined a waiting mention when the task is $closed before the stop is proven, and delivers it once after Todo ($form)", async ({ form, closed }) => {
    const f = await supersededInLine({ form, pushes: 1, files: false, comment: true, mentionFirst: true, closed });
    if (closed === "done") {
      await f.db.update(agentWakeupRequests).set({ createdAt: minute(-61) }).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        inArray(agentWakeupRequests.id, [f.mentionId!, f.newestId!])));
      await f.pass();
    }
    const requests = async () => (await f.wakes()).filter(wake => wake.id === f.mentionId || wake.id === f.newestId);
    const bothClosed = Array(2).fill(expect.objectContaining({ status: "skipped", error: "task_closed", runId: null }));
    expect(await requests()).toEqual(bothClosed);
    expect((await saved(f)).map(wake => queuedCommentIdsFromWakePayload(wake.payload))).toEqual([f.commentIds]);
    await stopIsProven(f);
    expect(await startedIds(f)).toEqual([]);
    await setStatus(f, "todo");
    expect(await deliveredComments(f)).toEqual(f.commentIds);
    expect(await requests()).toEqual(bothClosed);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  /** Each comment once, over all runs that start until nothing waits any more. */
  async function deliveredComments(f: Fixture) {
    for (let turn = 0; turn < 5; turn += 1) {
      await f.pass();
      const live = (await f.started()).filter(run => run.status === "queued");
      if (!live.length) break;
      expect(live).toHaveLength(1);
      await f.heartbeat.cancelRun(live[0]!.id);
    }
    return (await f.started()).flatMap(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined) ?? [])
      .filter(id => f.commentIds.includes(id)).toSorted();
  }
  const JOINED_LOG = "a comment stays joined to a saved review request";
  /** What the server logged about it, and that nothing a person wrote is in any warning. */
  function joinedWarnings(f: Fixture, warn: { mock: { calls: unknown[][] } }) {
    const all = warn.mock.calls.map(call => inspect(call, { depth: 12 }));
    expect(all.filter(text => text.includes("refused with") || text.includes(f.commentIds[0]!))).toEqual([]);
    return warn.mock.calls.filter(call => call[1] === JOINED_LOG).map(call => call[0]);
  }

  it.each(FORMS)("closes a review's request only when its comments are separated, and tries a failed separation again (%s)", async form => {
    const warn = vi.spyOn(logger, "warn");
    onTestFinished(() => warn.mockRestore());
    const f = await supersededInLine({ form, pushes: 1, files: false, people: 2, closed: "cancelled", separationFails: 2 });
    const review = async () => (await f.wakes()).find(wake => wake.id === f.newestId)!;
    // The request stays, with both comments, and says when it is tried again.
    const waits = async (attempts: number) => {
      expect(await review()).toMatchObject({ status: "deferred_issue_execution", error: "review_comments_not_separated",
        payload: { chatResume: { attempts, reason: "review_comments_not_separated" } } });
      expect(queuedCommentIdsFromWakePayload((await review()).payload)).toEqual(expect.arrayContaining(f.commentIds));
    };
    await waits(1);
    const sweep = () => f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await sweep();
    await waits(1);
    const due = () => f.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload},
      '{chatResume,nextAttemptAt}', to_jsonb(${minute(-1).toISOString()}::text))` }).where(eq(agentWakeupRequests.id, f.newestId!));
    await due();
    await sweep();
    await waits(2);
    expect(joinedWarnings(f, warn)).toEqual([{ requestId: f.newestId, reason: "failed" }, { requestId: f.newestId, reason: "failed" }]);
    await due();
    await sweep();
    expect(await review()).toMatchObject({ status: "skipped", error: "task_closed" });
    expect((await saved(f)).flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).toSorted()).toEqual(f.commentIds.toSorted());
    await stopIsProven(f);
    expect(await startedIds(f)).toEqual([]);
    await setStatus(f, "todo");
    expect(await deliveredComments(f)).toEqual(f.commentIds.toSorted());
    expect(await review()).toMatchObject({ status: "skipped", runId: null });
  }, 60_000);

  it.each(FORMS)("starts the newest review only when the comments that joined it are separated, also when that fails at first (%s)", async form => {
    const warn = vi.spyOn(logger, "warn");
    onTestFinished(() => warn.mockRestore());
    const f = await supersededInLine({ form, pushes: 1, files: false, people: 2, separationFails: 3 });
    await f.environmentStops();
    // Tried at the stop, with the proof, and again before the review could start.
    expect(joinedWarnings(f, warn)).toEqual(Array(3).fill({ requestId: f.newestId, reason: "failed" }));
    expect(await startedIds(f)).toEqual([]);
    // The next read of the same proof separates them. The review starts first, then the comments.
    await f.environmentStops();
    await f.pass();
    expect(await startedIds(f)).toEqual([f.newestId]);
    expect(await openHolds(f)).toEqual([]);
    expect(await deliveredComments(f)).toEqual(f.commentIds.toSorted());
  }, 60_000);

  it.each(FORMS)("starts the newest review with its own message, and delivers what two people wrote although an agent's comment joined as well (%s)", async form => {
    const f = await supersededInLine({ form, pushes: 1, files: false, people: 2, other: "an agent's" });
    await stopIsProven(f);
    expect(await startedIds(f)).toEqual([f.newestId]);
    expect(await deliveredComments(f)).toEqual(f.commentIds.toSorted());
  }, 60_000);

  // Longer than the attempts that a request has for starting. The wait for the comments is no failed start.
  it.each([7, 8, 9, 10])("still starts the newest review, once, after the separation of its comments failed %i times", async separationFails => {
    const f = await supersededInLine({ form: FORMS[1], pushes: 1, files: false, people: 2, separationFails });
    await f.environmentStops();
    const review = async () => (await f.wakes()).find(wake => wake.id === f.newestId)!;
    const tries = async () => Number((await f.db.execute<{ last_value: string }>(sql`select last_value from separation_tries`))[0]!.last_value);
    for (let sweep = 0; sweep < 12 && !(await startedIds(f)).length; sweep += 1) {
      const waiting = await review();
      expect(waiting).toMatchObject({ status: "deferred_issue_execution", error: "review_comments_not_separated" });
      expect(queuedCommentIdsFromWakePayload(waiting.payload)).toEqual(expect.arrayContaining(f.commentIds));
      await f.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload},
        '{chatResume,nextAttemptAt}', to_jsonb(${minute(-1).toISOString()}::text))` }).where(eq(agentWakeupRequests.id, f.newestId!));
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
    expect(await tries()).toBeGreaterThan(separationFails);
    expect(await startedIds(f)).toEqual([f.newestId]);
    expect(await deliveredComments(f)).toEqual(f.commentIds.toSorted());
  }, 90_000);

  it("gives a request its full attempts to start after it waited for its comments", async () => {
    const f = await supersededInLine({ form: FORMS[1], ...SAVED.review });
    const scope = { companyId: f.companyId, issueId: f.issueId, requestId: f.newestId! };
    const request = and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, f.newestId!));
    // The first refused start may come before the saved time of the wait for the comments: it starts a count of its own.
    await f.db.update(agentWakeupRequests).set({ createdAt: minute(-4 * 24 * 60), payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ chatResume: { attempts: 7,
      reason: "review_comments_not_separated", nextAttemptAt: minute(24 * 60).toISOString() } })}::jsonb` }).where(request);
    for (let attempts = 1; attempts <= 5; attempts += 1) {
      expect(await recordDeferredChatWakeDecline(f.db, scope, { retry: "resume_failed" })).toMatchObject({ outcome: "retry", reason: "resume_failed", attempts });
      // The saved time of the next try comes: only a try from then on uses up a step.
      await f.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload},
        '{chatResume,nextAttemptAt}', to_jsonb(${minute(-1).toISOString()}::text))` }).where(request);
    }
    expect(await recordDeferredChatWakeDecline(f.db, scope, { retry: "resume_failed" }))
      .toMatchObject({ outcome: "settled", reason: "retry_exhausted:resume_failed" });
  }, 60_000);

  // The wait for the next start can be a day long. It must not hold back the comments, which have a schedule of their own.
  it("starts the wait for the comments at its first step when they are not separated before the saved time of the next start", async () => {
    const f = await supersededInLine({ form: FORMS[1], pushes: 1, files: false, people: 2, separationFails: 5 });
    await f.environmentStops();
    const request = and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, f.newestId!));
    await f.db.update(agentWakeupRequests).set({ createdAt: minute(-8 * 60), payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ chatResume: { attempts: 5,
      reason: "resume_failed", nextAttemptAt: minute(24 * 60).toISOString() } })}::jsonb` }).where(request);
    // A notice that names the request skips the saved wait.
    const early = async () => {
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: f.newestId! });
      const [row] = await f.db.select().from(agentWakeupRequests).where(request);
      expect(row).toMatchObject({ status: "deferred_issue_execution", error: "review_comments_not_separated" });
      return row!.payload!.chatResume as { attempts: number; reason: string; nextAttemptAt: string };
    };
    const first = await early();
    expect(first).toMatchObject({ attempts: 1, reason: "review_comments_not_separated" });
    expect(Date.parse(first.nextAttemptAt)).toBeLessThanOrEqual(minute(1).getTime());
    // From then on, an early try of the same count keeps its step and its time.
    expect(await early()).toEqual(first);
    await f.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload},
      '{chatResume,nextAttemptAt}', to_jsonb(${minute(-1).toISOString()}::text))` }).where(request);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await startedIds(f)).toEqual([f.newestId]);
    expect(await deliveredComments(f)).toEqual(f.commentIds.toSorted());
  }, 60_000);
});
