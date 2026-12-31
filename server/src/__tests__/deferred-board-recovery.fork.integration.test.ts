// Fork: an undelivered wake is not a way out of a board hold.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns,
  issueComments, issueQuestionResponseDeliveries, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { boardAuthService } from "../services/board-auth.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryService } from "../services/recovery/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a board hold and a deferred request", () => {
  const h = createAttentionServiceHarness();

  async function held(kind: "native" | "watchdog" | "stranded" | "agent", ask = false) {
    const { db } = h;
    const { companyId, workerId: agentId, reviewerId, errorAgentId } = await h.seedCompany();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Member", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    const issueId = await h.insertIssue({ companyId, identifier: "ATN-1", title: "Prepare a summary", status: "blocked",
      assigneeAgentId: agentId, responsibleUserId: userId, blockedTransitionAt: new Date() });
    const runId = randomUUID();
    const native = kind === "native";
    let questionId: string | undefined;
    const cause = native ? "native_session_interrupted" : kind === "watchdog" ? "runner_harness_state_mismatch" : "stranded_assigned_issue";
    if (native || kind === "watchdog") {
      await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } })
        .where(eq(agents.id, agentId));
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", runtimeMode: "native",
        nativeIssueId: issueId, status: "running", driverKind: "pi_rpc", contextSnapshot: { issueId },
        responsibleUserId: userId, startedAt: new Date() });
      if (ask) {
        await db.update(issues).set({ status: "in_progress", executionRunId: runId }).where(eq(issues.id, issueId));
        const question = await issueThreadInteractionService(db).create({ id: issueId, companyId }, {
          kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: runId, addresseeUserId: userId,
          payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?", selectionMode: "single", required: true,
            options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
        }, { agentId, runId });
        questionId = question.id;
        await db.update(issues).set({ status: "blocked", executionRunId: null }).where(eq(issues.id, issueId));
      }
      await db.update(heartbeatRuns).set({ nativePhase: "terminal_failure", status: "failed", errorCode: cause,
        error: "The command may have run.", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureCode: cause,
        recoveryState: "blocked", failureDetail: { recoveryMode: "ambiguous_state", recoverable: false } });
    }
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: native || kind === "watchdog" ? "active_run_watchdog" : "stranded_assigned_issue",
      status: kind === "stranded" ? "escalated" : "active", ownerType: kind === "agent" ? "agent" : "board",
      ownerAgentId: kind === "agent" ? reviewerId : null, returnOwnerAgentId: agentId, cause, fingerprint: randomUUID(),
      evidence: native ? { runId, sourceFailureCode: cause, recoveryMode: "ambiguous_state" }
        : kind === "watchdog" ? { runId, recoveryDisposition: cause } : { routingPolicy: "board_escalation_no_takeover_v1" },
      wakePolicy: kind === "agent" ? { type: "bounded_recovery_owner" } : null, nextAction: "Review the interrupted work." }).returning();
    const heartbeat = heartbeatService(db);
    const sweep = () => recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).reconcileActiveRecoveryActions({ companyId });
    const action = async () => (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.id, hold!.id))))[0]!;
    const cards = async (view: "mine" | "company") => (await attentionService(db).list(companyId, { userId, view })).items
      .filter(item => item.relatedIssue?.id === issueId || item.subject.id === issueId)
      .map(item => [item.sourceKind, item.subject.id]);
    return { agentId, reviewerId, companyId, issueId, runId, userId, questionId, hold: hold!, heartbeat, sweep, action, cards };
  }

  it.each(["no wake", "peer comment", "question answer"])("keeps the native hold, its Retry and Company card: %s", async input => {
    const { db } = h;
    const f = await held("native", input === "question answer");
    const { companyId, issueId, runId, agentId, reviewerId } = f;
    // The saved-work decision is settled but still prohibits replay. It is not
    // the active board action that the general readiness sweep considers.
    const [files] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      ownerType: "board", returnOwnerAgentId: agentId, status: "resolved", outcome: "blocked", resolvedAt: new Date(),
      cause: "native_continuation_requires_reconciliation", fingerprint: randomUUID(), nextAction: "Retry from the last save.",
      evidence: { runId, automaticRecovery: { runId, policy: "preserve_without_replay_v1", actionOutcome: "unknown", replay: "blocked" } } }).returning();
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const board = [["recovery_action", f.hold.id]];
    expect(await f.cards("company")).toEqual(board);
    if (input === "question answer") {
      const { token } = await boardAuthService(db).createNamedBoardApiKey({ userId: f.userId, companyId, name: "Responder" });
      const app = express();
      app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      app.use(errorHandler);
      const response = await request(app).post(`/api/issues/${issueId}/interactions/${f.questionId}/respond`)
        .set("Authorization", `Bearer ${token}`).send({ answers: [{ questionId: "scope", optionIds: ["current"] }] }).expect(200);
      expect(response.body.status).toBe("answered");
      const [delivery] = await db.select().from(issueQuestionResponseDeliveries)
        .where(eq(issueQuestionResponseDeliveries.interactionId, f.questionId!));
      expect(delivery).toMatchObject({ status: "fallback_queued", deliveryMode: "wake_fallback", targetRunId: null });
      expect(await wakes()).toMatchObject([{ idempotencyKey: `question-response:${f.questionId}`, payload: { mutation: "interaction" } }]);
    } else if (input === "peer comment") {
      const [note] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: reviewerId, body: "I checked the figures." }).returning();
      await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "agent", requestedByActorId: reviewerId, payload: { issueId, mutation: "comment", commentId: note!.id },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: note!.id, wakeReason: "issue_commented", source: "issue.comment" } });
    }
    if (input !== "no wake") expect(await wakes()).toMatchObject([{ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { reason: input === "question answer" ? "process_identity_missing" : "execution_recovery",
        recoveryActionId: files!.id } } }]);
    expect(await f.cards("mine")).toEqual([]);
    await f.sweep();
    await f.sweep();
    expect.soft(await f.action()).toMatchObject({ status: "active", ownerType: "board", resolutionNote: null });
    expect.soft(await f.cards("company")).toEqual(board);
    expect.soft(await f.cards("mine")).toEqual([]);
    expect.soft(await getExecutionBlocker(db, companyId, issueId)).toMatchObject({ canRetry: true });
    expect(await wakes()).toMatchObject(input === "no wake" ? [] : [{ status: "deferred_issue_execution", runId: null }]);
    const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    expect(task).toMatchObject({ status: "blocked", executionRunId: null });
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
      .toEqual([{ id: runId }]);
  });

  it.each(["watchdog", "stranded", "agent"] as const)("distinguishes waiting input from a new path for %s", async kind => {
    const f = await held(kind);
    const { companyId, issueId, agentId } = f;
    const [note] = await h.db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: f.reviewerId,
      body: "Please check the figures." }).returning();
    await h.db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", status: "deferred_issue_execution",
      requestedByActorType: "agent", requestedByActorId: f.reviewerId, reason: "issue_commented",
      payload: { ...(kind === "stranded" ? { taskId: issueId } : { issueId }), commentId: note!.id } });
    await f.sweep();
    if (kind === "agent") {
      expect(await f.action()).toMatchObject({ status: "resolved", resolutionNote: "new_source_execution_path" });
      return;
    }
    expect.soft(await f.action()).toMatchObject({ status: f.hold.status, ownerType: "board", resolutionNote: null });
    expect.soft(await f.cards("company")).toEqual([["recovery_action", f.hold.id]]);
    expect.soft(await f.cards("mine")).toEqual([]);
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running", contextSnapshot: { issueId } });
    await f.sweep();
    expect(await f.action()).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "new_source_execution_path" });
  });

  it.each(["issueId", "taskId"] as const)("does not count the ended run's own claimed wake: %s", async key => {
    const { db } = h;
    const f = await held("native");
    const { companyId, agentId, issueId, runId } = f;
    // The run has ended; its wake is closed a moment later, by another transaction.
    const [own] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", status: "claimed",
      runId, claimedAt: new Date(), payload: { [key]: issueId } }).returning();
    const board = [["recovery_action", f.hold.id]];
    await f.sweep();
    expect.soft(await f.action()).toMatchObject({ status: "active", ownerType: "board", resolutionNote: null });
    expect.soft(await f.cards("company")).toEqual(board);
    expect.soft(await f.cards("mine")).toEqual([]);
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, own!.id)));
    await f.sweep();
    expect.soft(await f.action()).toMatchObject({ status: "active", ownerType: "board", resolutionNote: null });
    expect(await f.cards("mine")).toEqual([]);
  });

  it("still counts a claimed wake through its live run", async () => {
    const { db } = h;
    const f = await held("native");
    const { companyId, agentId, issueId } = f;
    const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running",
      contextSnapshot: { issueId } }).returning();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "claimed",
      runId: next!.id, claimedAt: new Date(), payload: { issueId } });
    await f.sweep();
    expect(await f.action()).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "new_source_execution_path" });
  });

  it("still counts a queued wake without a run", async () => {
    const f = await held("native");
    await h.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      status: "queued", payload: { issueId: f.issueId } });
    await f.sweep();
    expect(await f.action()).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "new_source_execution_path" });
    expect(await f.cards("company")).toEqual([]);
    expect(await f.cards("mine")).toEqual([]);
  });
});
