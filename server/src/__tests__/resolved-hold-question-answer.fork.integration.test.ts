import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, completionContracts, heartbeatRuns, issueComments, issueQuestionResponseDeliveries,
  issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { adoptSystemRecovery, updateSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { setupDeferredReceiptSuite } from "./helpers/deferred-execution-receipt-harness.js";

describe("a person's answer behind a recovery hold", () => {
  const ctx = setupDeferredReceiptSuite();
  // Observe the original wake and its queued run before adapter dispatch.
  beforeAll(() => closeProcessRunAdmission());
  afterAll(() => resetProcessRunAdmissionForTests());

  async function commitBlock(companyId: string, issueId: string, runId: string, userId: string, questionId: string) {
    const { db } = ctx;
    // Make the pending question historical during finalization, then current again.
    const [note] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "I will answer shortly.", createdAt: new Date(Date.now() + 1_000) }).returning();
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId, responsibleUserId: userId }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), schemaStatus: "accepted", resultJson: {
        result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked", summary: "Waiting for the report choice.",
          completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [],
            remainingWork: [{ description: "Write the report", blocksCompletion: true }] },
          blocker: { owner: { kind: "external", name: "Editor" }, scope: "current_track", reasonCode: "other", unblockAction: "Choose a report" },
          evidence: [], verification: [], attentionRequests: [], artifacts: [] },
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "blocked" },
      } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    expect(await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true })).toMatchObject({ phase: "committed" });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(decision).toMatchObject({ applicationState: "applied", toStatus: "blocked", decisionJson: { awaitingInteractionIds: [questionId] } });
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, note.id));
  }

  const cases = ["resolved", "decision", "no hold", "comment", "Stop", "turn Stop", "wrong actor", "unassigned", "closed", "already delivered"];
  it.each(cases)("preserves the saved input: %s", async scenario => {
    const { companyId, issue, source, agent, actorId } = await ctx.fixture();
    const { db, heartbeat } = ctx;
    const issueId = issue.id, runId = source.id, agentId = agent.id;
    await db.update(issues).set({ status: "in_progress", responsibleUserId: actorId }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ status: "running", errorCode: null, resultJson: null, scopeKind: "issue", runtimeMode: "native",
      nativeIssueId: issueId, startedAt: new Date(), finishedAt: null }).where(eq(heartbeatRuns.id, runId));
    const card = scenario === "comment" ? null : await issueThreadInteractionService(db).create({ id: issueId, companyId }, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: runId, addresseeUserId: actorId,
      payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?", selectionMode: "single", required: true,
        options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
    }, { agentId, runId });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    if (scenario === "decision" || scenario === "no hold") await commitBlock(companyId, issueId, runId, actorId, card!.id);
    else await db.update(heartbeatRuns).set({ status: "failed", nativePhase: "terminal_failure", errorCode: "native_session_interrupted",
      finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const [hold] = scenario === "no hold" ? [] : await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", ownerType: "system",
      fingerprint: `native-terminal:${runId}`, nextAction: "Recover workspace", evidence: { runId } }).returning();
    if (hold) await adoptSystemRecovery(db, { companyId, issueId, runId, actionId: hold.id });
    if (card) {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: actorId }; next(); });
      app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      const reply = await request(app).post(`/api/issues/${issueId}/interactions/${card.id}/respond`)
        .send({ answers: [{ questionId: "scope", optionIds: ["current"] }] }).expect(200);
      expect(reply.body.status).toBe("answered");
      const [delivery] = await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card.id));
      expect(delivery).toMatchObject({ status: "fallback_queued", deliveryMode: "wake_fallback", targetRunId: hold ? null : expect.any(String) });
    } else {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: actorId, body: "Continue the report." }).returning();
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: actorId, payload: { issueId, commentId: comment.id },
        contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] } });
    }
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      card ? eq(agentWakeupRequests.idempotencyKey, `question-response:${card.id}`) : undefined));
    const runs = () => db.select({ id: heartbeatRuns.id, wake: heartbeatRuns.wakeupRequestId, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId)));
    const [saved] = await wakes();
    const pass = () => heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: saved.id, onError: e => { throw e; } });
    if (hold) {
      expect(saved).toMatchObject({ status: "deferred_issue_execution", requestedByActorType: "user", runId: null,
        payload: { executionWait: { reason: "execution_recovery", recoveryActionId: hold.id } } });
      expect(await runs()).toEqual([]);
      if (scenario === "Stop") {
        const stop = new Date(saved.requestedAt.getTime() + 1);
        await db.update(heartbeatRuns).set({ finishedAt: stop, resultJson: { cancellation: {
          ...requestedRunCancellation({ cancelledByActorType: "user" }, "Stop"), recordedAt: stop.toISOString(),
        } } }).where(eq(heartbeatRuns.id, runId));
      }
      if (scenario === "turn Stop") await db.update(heartbeatRuns).set({ resultJson: {
        personStop: { userId: actorId, requestedAt: new Date(saved.requestedAt.getTime() + 1).toISOString() },
      } }).where(eq(heartbeatRuns.id, runId));
      if (scenario === "wrong actor") await db.update(agentWakeupRequests).set({ requestedByActorId: "another-user" }).where(eq(agentWakeupRequests.id, saved.id));
      if (scenario === "unassigned") await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, issueId));
      if (scenario === "closed") await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, issueId));
      if (scenario === "already delivered") await db.insert(heartbeatRuns).values({ companyId, agentId, issueId,
        status: "succeeded", startedAt: new Date(), finishedAt: new Date(),
        contextSnapshot: { issueId, interactionId: card!.id, interactionStatus: "answered" } });
      const [adopted] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id));
      const current = readSystemRecovery(adopted.evidence)!;
      expect(await updateSystemRecovery(db, { companyId, issueId, runId, actionId: hold.id }, current,
        { ...current, state: "complete", phase: "reconcile_effects", revision: current.revision + 1, attempts: 1 })).toBe(true);
      expect(await issueRecoveryActionService(db).resolveActiveForIssue({ companyId, sourceIssueId: issueId,
        actionId: hold.id, status: "resolved", outcome: "restored" })).toMatchObject({ status: "resolved" });
      if (scenario === "resolved") {
        // Resolving recovery alone does not authorize checkout of an unrelated block.
        await pass();
        expect(await runs()).toEqual([]);
        expect(await wakes()).toMatchObject([{ id: saved.id, status: "deferred_issue_execution", runId: null }]);
      }
      if (scenario !== "closed" && scenario !== "decision") await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    }
    const before = await runs();
    await Promise.all([pass(), pass()]);
    await pass();
    if (!["resolved", "decision", "no hold", "comment"].includes(scenario)) {
      expect(await runs()).toEqual(before);
      expect(await wakes()).toMatchObject([{ id: saved.id, status: "deferred_issue_execution", runId: null }]);
    } else if (card) {
      const queued = await runs();
      expect(queued).toMatchObject([{ wake: saved.id, context: { interactionId: card.id, interactionStatus: "answered" } }]);
      expect(await wakes()).toMatchObject([{ id: saved.id, status: "queued", runId: queued[0].id }]);
      expect((await wakes())[0].payload?.executionWait).toBeUndefined();
      const responses = await materializeNativeInteractionResponses({ db, companyId, issueId, runId: queued[0].id, agentId,
        interactionIds: [String(queued[0].context?.interactionId)] });
      expect(responses).toMatchObject([{ interactionId: card.id, response: { status: "answered" } }]);
      resetProcessRunAdmissionForTests();
      try {
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
        const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued[0].id));
        expect(finished).toMatchObject({ status: "succeeded", stdoutExcerpt: expect.stringContaining("receipt-proof") });
        await pass();
        expect((await runs()).filter(run => run.wake === saved.id)).toHaveLength(1);
      } finally { closeProcessRunAdmission(); }
    } else expect(await runs()).toMatchObject([{ context: { wakeCommentId: saved.payload?.commentId } }]);
  });
});
