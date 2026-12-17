// test-budget:allow-standalone-db: exercise the real chat outbox, restart Retry and competing wake admissions in one isolated queue.
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, chatActions, chatEndpoints, companies, createDb, environmentLeases, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations, runIdentityContexts, startEmbeddedPostgresTestDatabase, toolApplications,
  toolConnections,
} from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { createQueuedCommentQueue } from "../../modules/wake-queue/index.js";
import { createBoardQueuedCommentSteering, findAutomaticSteeringHead, readBoardQueuedComments } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { PersistedExecutionWaitRefusal } from "../deferred-execution-wait.js";
import { externalObjectService } from "../external-objects.js";
import { issueReferenceService } from "../issue-references.js";
import { deliverConversationComments, prepareConversationTurn } from "../agent-conversations.js";
import { heartbeatService } from "../heartbeat.js";
import { withRemoteRunnerTurnProof } from "../native-runtime/native-session-executor.js";
import { readRemoteRunnerRecoveryError, RemoteRunnerRecoveryError } from "../native-runtime/remote-runner-recovery-diagnostics.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { steerGitHubInboundWake } from "../chat-channels/github/inbound-steering.js";
import { createDurableChatWakeupRequest } from "../durable-chat-wakeup.js";
import { buildPaperclipWakePayload } from "./run-preparation.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("interrupted-followup-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

async function recoveryFromJournal(pendingTurn: boolean) {
  const root = await mkdtemp(path.join(tmpdir(), "followup-journal-"));
  try {
    await mkdir(path.join(root, "control-plane"));
    await writeFile(path.join(root, "control-plane", "control-plane-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.control-plane-state.v2", connectionCount: 1, ackedSourceSeq: 1,
      committedEvents: [{ sourceSeq: 1, eventType: "session.started" }],
      commands: [{ type: "run.prepare", status: "completed" }, { type: "session.open", status: "completed" },
        ...(pendingTurn ? [{ type: "turn.start", status: "pending" }] : [])],
    }));
    const error = new RemoteRunnerRecoveryError({ stage: "process_verification", reason: "process_not_running",
      runnerSettled: true, runnerLifecycle: "ready" });
    const recovery = readRemoteRunnerRecoveryError(withRemoteRunnerTurnProof(error, root));
    expect(recovery?.providerTurnIssued).toBe(pendingTurn ? undefined : false);
    return recovery;
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

const shouldCarry = ["superseded", "no retry", "late retry", "retry wins", "deleted primary", "task deleted primary",
  "task reordered deleted primary", "chat reordered deleted primary", "task resume saved correction", "task new correction",
  "message during carried opening"];
const shouldHold = ["pending turn.start", "missing journal", "task missing journal", "turn started", "tool started", "tool progressed"];
it.each([...shouldCarry, ...shouldHold, "answered", "new session", "later attempt", "different generation",
  "stopped", "unrelated failure", "deleted", "different person"])(
  "delivers each still-owed message once after losing a runner: %s", async scenario => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), actor = "local-board";
    const source = randomUUID(), wakeId = randomUUID(), first = randomUUID(), followup = randomUUID(), notice = randomUUID();
    const earlier = new Date(Date.now() - 30_000);
    const scope = { companyId, agentId };
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `T${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType: "paperclip_runner", status: "running",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const task = scenario.startsWith("task ");
    const correction = scenario.endsWith("correction") ? randomUUID() : null;
    const reorder = scenario.includes("reordered");
    const chat = { id: issueId, companyId, conversationAgentId: task ? null : agentId };
    await db.insert(issues).values({ ...chat, title: "Example", assigneeAgentId: agentId, responsibleUserId: actor,
      status: "in_progress", conversationState: task ? null : "waiting", conversationUserId: task ? null : actor,
      conversationSessionGeneration: scenario === "different generation" ? 1 : 0 });
    const person = { companyId, issueId, authorType: "user", authorUserId: actor } as const;
    await db.insert(issueComments).values({ ...person, id: first, body: "First question", createdAt: earlier, updatedAt: earlier,
      deletedAt: scenario === "deleted" ? new Date() : null });
    const second = randomUUID();
    if (reorder) await db.insert(issueComments).values({ ...person, id: second, body: "Read this before the first question",
      createdAt: new Date(earlier.getTime() + 1000) });
    const primary = scenario.endsWith("deleted primary") ? randomUUID() : first;
    const savedIds = reorder ? [second, first, primary] : primary !== first ? [first, primary] : [first];
    const initialIds = reorder ? [first, second, primary] : scenario === "no retry" ? [first, notice] : savedIds;
    if (primary !== first) await db.insert(issueComments).values({ ...person, id: primary, body: "Other question" });
    const request = { ...scope, source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: actor };
    await db.insert(agentWakeupRequests).values({ ...request, id: wakeId, status: reorder ? "queued" : "failed", runId: source,
      requestedByActorId: scenario === "different person" ? "other-user" : actor, reason: "issue_commented",
      idempotencyKey: task ? null : `conversation-comment:${primary}`,
      payload: withQueuedCommentIdsInWakePayload({ issueId }, initialIds) });
    const remoteRunnerRecovery = scenario.endsWith("missing journal") || scenario === "retry wins"
      ? { stage: "process_verification", reason: "process_not_running", runnerSettled: true, runnerLifecycle: "ready" }
      : await recoveryFromJournal(scenario === "pending turn.start");
    await db.insert(heartbeatRuns).values({ ...scope, id: source, issueId, nativeIssueId: issueId, wakeupRequestId: wakeId,
      runtimeMode: "native", status: "queued", createdAt: earlier,
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentIds: initialIds,
        wakeCommentId: primary, conversationSessionGeneration: 0 } });
    if (reorder) {
      const references = issueReferenceService(db);
      const objects = externalObjectService(db);
      const queue = createQueuedCommentQueue(db, {
        syncCommentReferences: references.syncComment,
        deleteCommentReferenceSource: references.deleteCommentSource,
        syncCommentExternalObjectsSafely: objects.syncCommentSafely,
      });
      const issue = { ...chat, assigneeAgentId: agentId, executionRunId: null };
      const user = { actorType: "user", actorId: actor, agentId: null, agentApiKeyId: null, runId: null } as const;
      const initial = await queue.readBoardQueue({ executor: db, issue, actor: user, activeRun: null });
      expect(initial.entries.map(entry => entry.comment.id)).toEqual(initialIds);
      const reordered = await queue.reorderQueuedComments({ issue, actor: user, queueId: wakeId,
        revision: initial.revision, orderedCommentIds: savedIds, now: new Date() });
      expect(reordered.queue.entries.map(entry => entry.comment.id)).toEqual(savedIds);
      await db.update(agentWakeupRequests).set({ status: "failed" }).where(eq(agentWakeupRequests.id, wakeId));
    }
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_session_interrupted",
      error: scenario === "unrelated failure" ? "adapter_failed" : "runner_remote_process_identity_unavailable",
      resultJson: { remoteRunnerRecovery, ...(scenario === "stopped" ? { personStop: { returned: [first] } } : {}) },
      startedAt: earlier, finishedAt: new Date() }).where(eq(heartbeatRuns.id, source));
    await db.insert(heartbeatRunEvents).values({ ...scope, runId: source, eventType: "native.remote_runner_recovery_failed", seq: 2,
      payload: { remoteRunnerRecovery } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: source, phase: "terminal_failure", attempt: 1,
      failureCode: "native_session_interrupted", failureDetail: { message: "runner_remote_process_identity_unavailable", recoverable: false } });
    const lease = { companyId, id: randomUUID(), issueId, heartbeatRunId: source, provider: "boat", providerLeaseId: randomUUID() };
    await db.insert(environmentLeases).values({ ...lease, status: "expired", cleanupStatus: "success", releasedAt: new Date(),
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
    // Occupy the only execution slot on other work so the actual winner stays queued for inspection.
    await db.insert(heartbeatRuns).values({ ...scope, status: "running", startedAt: earlier });
    const events = new Map([["turn started", "turn.started"], ["tool started", "tool.execution.started"], ["tool progressed", "tool.execution.progressed"]]);
    const eventType = events.get(scenario);
    if (eventType) await db.insert(heartbeatRunEvents).values({ ...scope, runId: source, eventType, seq: 1 });
    if (scenario === "later attempt") await db.insert(heartbeatRuns).values({ ...scope, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "succeeded", finishedAt: new Date() });
    if (scenario === "answered") await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
      createdByRunId: source, body: "First answer" });
    await db.insert(issueComments).values([{ companyId, issueId, id: notice, authorType: "system", body: "New session", conversationSessionGeneration: 0 },
      { ...person, id: followup, body: scenario === "new session" ? "/new" : "Second question", clientRequestId: randomUUID() }]);
    const service = heartbeatService(db);
    const retry = primary !== first || scenario === "superseded" || scenario === "retry wins"
      ? await requestInterruptedNativeTurnRetry(db, source) : null;
    if (primary !== first) {
      if (!retry?.requested) throw new Error("missing restart receipt");
      const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId));
      expect(receipt.payload?.taskRetry).toMatchObject({ wakeCommentIds: savedIds });
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, primary));
      expect(await requestInterruptedNativeTurnRetry(db, source)).toEqual({ requested: false, reason: "message_unavailable" });
    }
    if (scenario === "retry wins") {
      await db.insert(agentWakeupRequests).values({ ...request, reason: "issue_execution_deferred", status: "deferred_issue_execution",
        idempotencyKey: `conversation-comment:${followup}`, payload: { issueId, commentId: followup, executionWait: { reason: "execution_recovery" },
          _paperclipWakeContext: { issueId, wakeReason: "issue_commented", commentId: followup, wakeCommentId: followup, wakeCommentIds: [followup] } } });
    } else if (task) {
      const send = (commentId: string) => service.wakeup(agentId, {
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: actor, payload: { issueId, commentId, mutation: "comment" },
        contextSnapshot: { issueId, wakeCommentId: commentId, source: "issue.comment" },
      });
      if (correction) {
        await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
        await expect(send(followup)).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
        const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")));
        expect(saved.payload?.commentId).toBe(followup);
        await db.insert(issueComments).values({ ...person, id: correction, body: "Correction to the second question" });
        const resume = scenario === "task resume saved correction";
        if (resume) await expect(send(correction)).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
        await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId));
        // The first saved receipt triggers admission, not necessarily the last instruction.
        if (resume) await service.resumeDeferredExecutionReceipts({ companyId, requestId: saved.id });
        else await send(correction);
      } else await send(followup);
    } else {
      await deliverConversationComments(db, chat, service.wakeup);
    }
    if (retry) {
      if (!retry.requested) throw new Error(retry.reason);
      await service.resumeTaskRetry(companyId, retry.requestId);
      const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId));
      expect(receipt.status).toBe(scenario === "retry wins" ? "coalesced" : "skipped");
      if (scenario !== "retry wins") expect(receipt.error).toBe("task_retry_superseded");
    } else if (scenario === "late retry") {
      expect(await requestInterruptedNativeTurnRetry(db, source)).toEqual({ requested: false, reason: "retry_stale" });
    }
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);
    const [winner] = queued;
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, winner.wakeupRequestId!));
    const expected = correction ? [first, followup, correction] : reorder ? [second, first, followup]
      : shouldCarry.includes(scenario) ? [first, followup] : [followup];
    const current = correction ?? followup;
    expect.soft(winner.contextSnapshot?.wakeCommentIds).toEqual(expected);
    expect.soft(winner.contextSnapshot?.wakeCommentId).toBe(current);
    expect.soft(queuedCommentIdsFromWakePayload(wake.payload)).toEqual(expected);
    expect.soft(wake.payload?.commentId).toBe(current);
    const { context } = await prepareConversationTurn(db, winner);
    const payload = await buildPaperclipWakePayload({ db, ...scope, runId: winner.id, contextSnapshot: context });
    expect(payload?.comments.map(comment => comment.id)).toEqual(expected);
    if (scenario === "message during carried opening") {
      const [run] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId,
        startedAt: new Date(), contextSnapshot: { ...context, paperclipWake: payload } })
        .where(eq(heartbeatRuns.id, winner.id)).returning();
      const [issue] = await db.update(issues).set({ executionRunId: winner.id }).where(eq(issues.id, issueId)).returning();
      // A progress comment clears the ordinary first-reply fence, but it is not the opening final.
      await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
        createdByRunId: run.id, body: "Work in progress" });
      const [later] = await db.insert(issueComments).values({ ...person, body: "Another question", clientRequestId: randomUUID() }).returning();
      await deliverConversationComments(db, issue, service.wakeup);
      const user = { actorType: "user", actorId: actor, agentId: null, agentApiKeyId: null, runId: null } as const;
      const board = await readBoardQueuedComments({ executor: db, issue, activeRun: await service.getRunIssueControl(run.id), actor: user });
      expect.soft(board.entries[0]).toMatchObject({ automaticHold: "next_run", comment: { id: later.id } });
      expect.soft(board.steeringDisposition).toBe("unsupported");
      expect.soft(await findAutomaticSteeringHead(db, issue, run, false)).toBeNull();
      const steer = createBoardQueuedCommentSteering(db, { requireQueueHead: true });
      await expect(steer({ issue, actor: user, targetRunId: run.id, queueId: board.queueId!,
        revision: board.revision, commentId: later.id })).rejects.toMatchObject({ code: "queued_response_requires_fresh_session" });
      const reload = createDb(postgres.connectionString);
      try {
        const [saved] = await reload.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, board.queueId!));
        expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null });
        expect(queuedCommentIdsFromWakePayload(saved.payload)).toEqual([later.id]);
      } finally { await reload.$client.end(); }
    }
    const warnings = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
      .filter(row => row.presentation?.tone === "warning");
    expect(warnings).toHaveLength(shouldHold.includes(scenario) ? 1 : 0);
    if (shouldHold.includes(scenario)) {
      expect(warnings[0]).toMatchObject({ authorType: "system", authorUserId: null, authorAgentId: null,
        metadata: { recoveryResponsibility: "user", sections: [{ rows: [{ type: "run_link", runId: source }] }] } });
      expect(warnings[0].metadata?.sourceRunId).toBeUndefined();
      expect(warnings[0].body).toContain(`#comment-${first}`);
      expect(warnings[0].body).toContain("The new message was queued separately.");
      expect(warnings[0].body).not.toMatch(/\byour\b/i);
      const audit = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
        eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.comment_added")));
      expect(audit).toMatchObject([{ runId: null, details: { commentId: warnings[0].id, sourceRunId: source,
        heldCommentIds: [first], successorRunId: winner.id } }]);
    }
  });

// A later message must not join a turn whose reply cannot be attributed to it: before a chat turn's first reply the run's
// one reply is credited to every message it received, and a carried batch's opening answer cannot be attributed once a
// steer joins it. A reply that answered only the steered message would leave the first one silently unanswered.
it.each(["chat steer before first reply", "chat steer after first reply", "github during carried opening",
  "github before first reply"])(
  "holds a later message the turn cannot attribute: %s", async scenario => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), actor = "local-board";
    const github = scenario.startsWith("github"), replied = scenario.includes("after first reply");
    const carried = scenario.includes("carried"), held = scenario === "chat steer before first reply" || carried;
    const conversationId = randomUUID(), started = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `S${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType: "paperclip_runner", status: "running",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId, responsibleUserId: actor,
      status: "in_progress", conversationAgentId: github ? null : agentId, conversationState: github ? null : "waiting",
      conversationUserId: github ? null : actor, conversationSessionGeneration: 0 });
    const person = { companyId, issueId, authorType: "user", authorUserId: actor } as const;
    const [first] = await db.insert(issueComments).values({ ...person, body: "Run the long check, then report", createdAt: started })
      .returning();
    const [interrupted] = carried ? await db.insert(issueComments).values({ ...person, body: "Check the build first",
      createdAt: new Date(started.getTime() - 30_000) }).returning() : [];
    const opening = interrupted ? [interrupted.id, first.id] : [first.id];
    const [identity] = await db.insert(runIdentityContexts).values({ companyId, runId, revision: 1, responsibleUserId: actor,
      cause: "run_start", correlationId: randomUUID(), status: "accepted", acceptedAt: started }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, id: runId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", responsibleUserId: actor, activeIdentityContextId: identity.id,
      createdAt: started, startedAt: started,
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: first.id, wakeCommentIds: opening,
        ...(interrupted ? { carriedQuestionCommentIds: [interrupted.id] } : {}),
        conversationSessionGeneration: 0, ...(github ? { chatConversationId: conversationId } : {}) } }).returning();
    const [issue] = await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issueId)).returning();
    if (replied) await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
      createdByRunId: run.id, body: "Started the check; it takes a few minutes" });
    const [later] = await db.insert(issueComments).values({ ...person, body: "Also tell me the version", clientRequestId: randomUUID() })
      .returning();
    const steered = () => db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, run.id),
      eq(runIdentityContexts.messageId, later.id), eq(runIdentityContexts.cause, "steering")));
    let wakeId: string;
    if (github) {
      const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: `github-${randomUUID()}`,
        name: "GitHub", type: "mcp_http", status: "active" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application.id, name: "GitHub",
        uid: `github-${randomUUID()}`, connectionKind: "managed", ownership: "customer", transport: "mcp_remote" }).returning();
      const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection.id, provider: "github",
        publicId: `example/${companyId.slice(0, 6)}`, assignedAgentId: agentId }).returning();
      const payload = { agentId, issueId, commentId: later.id, requestedByActorType: "user", requestedByActorId: actor };
      const [action] = await db.insert(chatActions).values({ companyId, endpointId: endpoint.id, kind: "message",
        providerActionId: randomUUID(), payload }).returning();
      const request = createDurableChatWakeupRequest({ id: action.id, companyId, agentId, issueId, commentId: later.id,
        requestedByActorType: "user", requestedByActorId: actor, requestedAt: action.createdAt, authorize: async () => {} });
      await db.insert(agentWakeupRequests).values({ id: action.id, companyId, agentId, source: "on_demand", triggerDetail: "manual",
        reason: "issue_commented", status: "deferred_issue_execution", idempotencyKey: request.idempotencyKey,
        requestedByActorType: "user", requestedByActorId: actor,
        payload: withQueuedCommentIdsInWakePayload({ issueId, commentId: later.id }, [later.id]) });
      const authorize = (async () => ({ issue, conversation: { id: conversationId } })) as unknown as Parameters<typeof steerGitHubInboundWake>[3];
      // No live runner answers here, so a delivery that gets that far fails; what counts is whether it was attempted.
      await steerGitHubInboundWake(db, action, request, authorize).catch(() => undefined);
      wakeId = action.id;
    } else {
      await deliverConversationComments(db, issue, heartbeatService(db).wakeup);
      const user = { actorType: "user", actorId: actor, agentId: null, agentApiKeyId: null, runId: null } as const;
      const board = await readBoardQueuedComments({ executor: db, issue, activeRun: run, actor: user });
      expect(board.entries.map(entry => entry.comment.id)).toEqual([later.id]);
      const steer = createBoardQueuedCommentSteering(db, { requireQueueHead: true });
      const refusal = await steer({ issue, actor: user, targetRunId: run.id, queueId: board.queueId!, revision: board.revision,
        commentId: later.id }).then(() => null, (error: { code?: string }) => error);
      // Without a live runner a delivery that gets past the hold fails too, so tell the hold by its own reason.
      const reason = "The agent has not replied yet. This message stays queued for its next turn.";
      if (!held) expect((refusal as { message?: string } | null)?.message).not.toBe(reason);
      else {
        expect(refusal).toMatchObject({ code: "steering_temporarily_unavailable", message: reason });
        // Steer is not offered (with no live runner here the board reads the session as unavailable anyway).
        expect(board.steeringDisposition).not.toBe("available");
      }
      wakeId = board.queueId!;
    }
    if (!held) {
      // An ordinary GitHub review still takes a new message before its first reply (a new commit updates the review).
      if (github) expect(await steered()).toHaveLength(1);
      return;
    }
    // The board reserves a Steer's identity before it takes the queue lock; GitHub delivery reserves it only to send.
    if (github) expect(await steered()).toHaveLength(0);
    const reload = createDb(postgres.connectionString);
    try {
      const [saved] = await reload.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
      expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect(saved.payload?.githubSteering).toBeUndefined();
      expect(queuedCommentIdsFromWakePayload(saved.payload)).toEqual([later.id]);
    } finally { await reload.$client.end(); }
  });
