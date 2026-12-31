// test-budget:allow-standalone-db: isolate the native decision and the release drain on the same saved queue.
import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues, issueThreadInteractions,
  nativeRunFinalizations, statusDecisionEffects, statusDecisions,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createWakeQueue } from "../../modules/wake-queue/index.js";
import { CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { executionProjectionForRun } from "../execution-projection.js";
import { filterZombieCoalesceTarget } from "../heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../heartbeat/queue.js";
import { mergeCoalescedContextSnapshot } from "../heartbeat/run-preparation.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { nativeGovernedWaitResult } from "./native-session-executor.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

describe("a card resolved after the result but before native finalization", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), userId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-card-response-", { localOnly: true });
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "RPT", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
  }, 120_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function park(followUp: boolean, confirmation = false, mismatch?: string, final?: string) {
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const contractId = randomUUID(), runnerId = randomUUID(), sourceWakeId = randomUUID();
    const identity = { companyId, issueId, runId, agentId, sessionId };
    const contract = { revision: "v1", objective: "Write report", criteria: [{ id: "objective", requirement: "Write report" }] };
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "active", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: contract.objective, status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "v1", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: contract, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    const [question] = final ? await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
      authorUserId: userId, body: "Is the report ready?" }).returning() : [];
    await db.insert(agentWakeupRequests).values({ id: sourceWakeId, companyId, agentId, runId, source: "automation", status: "claimed",
      reason: question ? "issue_commented" : followUp ? "issue_status_changed" : "issue_assigned",
      ...(question && { requestedByActorType: "user", requestedByActorId: userId }),
      payload: { issueId, ...(question && { commentId: question.id }),
        ...(followUp ? { continuationIdempotencyKey: "native-completion-incomplete" } : {}) } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "running", startedAt: new Date(),
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
      completionContractId: contractId, completionContractSha256: contractId, wakeupRequestId: sourceWakeId,
      responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const controlPlaneSourceInstanceId = randomUUID();
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId,
      completionContractSha256: contractId, sourceInstanceId: runnerId, controlPlaneSourceInstanceId });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
    const sourceRunId = mismatch === "other run" ? randomUUID() : runId;
    if (sourceRunId !== runId) await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, status: "succeeded", finishedAt: new Date() });
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId, createdByAgentId: agentId,
      status: "pending", title: "Report format", continuationPolicy: "wake_assignee", effectiveResolverPolicy: "human_only",
      kind: confirmation ? "request_confirmation" : "ask_user_questions",
      payload: confirmation ? { version: 1, prompt: "Use text?" } : { version: 1, questions: [{ id: "format", prompt: "Which format?",
        selectionMode: "single", required: true, options: [{ id: "text", label: "Text" }, { id: "pdf", label: "PDF" }] }] } }).returning();
    const result = nativeGovernedWaitResult({ interaction: card!, completionContract: contract });
    if (mismatch === "other card") result.continuation!.idempotencyKey = `interaction-response:${randomUUID()}`;
    if (final) {
      const shared = { schema: "paperclip.prp.event.v1", schemaVersion: 1, runId, normalizedSessionId: sessionId,
        turnId: runId, sourceSeq: 1, priority: 0, emittedAt: new Date().toISOString() } as const;
      await port.appendEvent({ ...shared, sourceEventId: "final", sourceInstanceId: runnerId, sourceKind: "runner",
        eventType: "item.completed", payload: { kind: "agentMessage", channel: "final", text: final } });
      await port.appendEvent({ ...shared, sourceEventId: "accepted", sourceInstanceId: controlPlaneSourceInstanceId,
        sourceKind: "control_plane", eventType: "run.result.accepted", payload: { result } });
    }
    await port.completeRun({ result, ...(final && { turnId: runId }),
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" }, callerResultId: randomUUID() });
    const finish = async () => {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [saved] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.id, saved!.decisionId!));
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return { saved, decision, issue, run };
    };
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId), ne(agentWakeupRequests.id, sourceWakeId)));
    const resolve = async (status: "answered" | "accepted" | "rejected") => {
      if (status === "answered") await issueThreadInteractionService(db).answerQuestions({ id: issueId, companyId }, card!.id,
        { answers: [{ questionId: "format", optionIds: ["text"] }] }, { userId });
      else await db.update(issueThreadInteractions).set({ status, resolvedAt: new Date(), resolvedByUserId: userId,
        result: { version: 1, outcome: status } }).where(eq(issueThreadInteractions.id, card!.id));
      // The two delivery paths write different keys, but both defer this typed receipt behind the writer.
      const payload = { issueId, mutation: "interaction", sourceRunId, interactionId: card!.id, interactionKind: card!.kind, interactionStatus: status };
      const wakeId = randomUUID();
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        idempotencyKey: confirmation ? `interaction:${card!.id}:${status}` : `question-response:${card!.id}`,
        payload: { ...payload, _paperclipWakeContext: { ...payload, taskId: issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } } });
      if (!confirmation) await db.update(issueQuestionResponseDeliveries).set({ status: "fallback_queued", deliveryMode: "wake_fallback" })
        .where(eq(issueQuestionResponseDeliveries.interactionId, card!.id));
      return wakeId;
    };
    return { ...identity, cardId: card!.id, finish, wakes, resolve };
  }

  it.each([
    ["answered", false], ["answered", true], ["rejected", false], ["accepted", false],
  ] as const)("%s before commit (incomplete follow-up: %s) leaves exactly the response turn", async (status, followUp) => {
    const f = await park(followUp, status !== "answered");
    const wakeId = await f.resolve(status);
    const { saved, decision, issue, run } = await f.finish();
    expect(saved).toMatchObject({ phase: "committed", failureCode: null });
    expect(await f.wakes()).toMatchObject([{ id: wakeId, status: "deferred_issue_execution", runId: null }]);
    const reasonCode = "governance_response_continuation_queued";
    expect(decision).toMatchObject({ applicationState: "applied", reasonCode, decisionJson: { effects: [] } });
    expect(issue).toMatchObject({ status: "in_review", lastStatusDecisionId: decision!.id, checkoutRunId: null });
    expect(run).toMatchObject({ status: "succeeded", nativePhase: "committed", resultJson: { finalizationPhase: "committed",
      finalizationReasonCode: reasonCode, issueStatusAfter: "in_review" } });
    expect(await executionProjectionForRun(db, companyId, f.runId)).toMatchObject({ phase: "completed", label: "Completed" });
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toEqual([]);
    const effects = await db.select().from(statusDecisionEffects).where(eq(statusDecisionEffects.decisionId, decision!.id));
    expect(effects.map(row => row.effectKind)).toEqual(["issue_status_projection"]);

    const unexpected = async (): Promise<never> => { throw new Error("Unexpected escalation"); };
    const queue = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId, resolveSessionBeforeForWakeup: async () => null,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: unexpected, escalateStrandedRecoveryIssueInPlace: unexpected },
    });
    await queue.releaseIssueExecution({ companyId, runId: f.runId, now: new Date() });
    const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), ne(heartbeatRuns.id, f.runId)));
    expect(next).toMatchObject([{ status: "queued", wakeupRequestId: wakeId, contextSnapshot: {
      issueId: f.issueId, interactionId: f.cardId, interactionStatus: status } }]);
    expect(await f.wakes()).toMatchObject([{ id: wakeId, runId: next[0]!.id }]);
  });

  it("keeps the final and exactly one answer wake when the card is answered before status commit", async () => {
    const final = "The report is ready.";
    const f = await park(false, false, undefined, final);
    const wakeId = await f.resolve("answered");
    const { decision } = await f.finish();
    expect(decision?.reasonCode).toBe("governance_response_continuation_queued");
    await recoverCommittedNativeChatResponse(db, f);
    await recoverCommittedNativeChatResponse(db, f);
    expect(await f.wakes()).toMatchObject([{ id: wakeId }]);
    const replies = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, f.runId));
    expect(replies.map(row => row.body)).toEqual([final]);
  });

  it("keeps the same task status when the answer comes after commit", async () => {
    const f = await park(false);
    const { saved, decision } = await f.finish();
    expect(saved).toMatchObject({ phase: "committed" });
    expect(decision).toMatchObject({ reasonCode: "governed_response_waiting", toStatus: "in_review" });
    expect(await f.wakes()).toEqual([]);
    await f.resolve("answered");
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue).toMatchObject({ status: "in_review", checkoutRunId: null });
    expect(await executionProjectionForRun(db, companyId, f.runId)).toMatchObject({ phase: "completed" });
  });

  it("retries a saved incomplete decision once the missing wake arrives", async () => {
    const f = await park(true);
    const wakeId = await f.resolve("answered");
    const [wake] = await db.delete(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)).returning();
    const first = await f.finish();
    expect(first.saved).toMatchObject({ phase: "retryable_failure", failureCode: "completion_evidence_incomplete" });
    // Only the wake changed: the result, evidence and task version are the same as on the previous server.
    await db.insert(agentWakeupRequests).values(wake!);
    const retry = await f.finish();
    expect(retry.saved).toMatchObject({ phase: "committed", failureCode: null });
    expect(retry.saved!.assessmentId).not.toBe(first.saved!.assessmentId);
    expect(retry.decision).toMatchObject({ reasonCode: "governance_response_continuation_queued", decisionJson: { effects: [] } });
    expect(await executionProjectionForRun(db, companyId, f.runId)).toMatchObject({ phase: "completed" });
    expect(await f.wakes()).toMatchObject([{ id: wakeId }]);
  });

  it("does not clear the checkout of the run already carrying the answer", async () => {
    const f = await park(true);
    const wakeId = await f.resolve("answered"), successor = randomUUID();
    await db.insert(heartbeatRuns).values({ id: successor, companyId, agentId: f.agentId, issueId: f.issueId, status: "running",
      startedAt: new Date(), wakeupRequestId: wakeId, contextSnapshot: { issueId: f.issueId, interactionId: f.cardId, interactionStatus: "answered" } });
    await db.update(agentWakeupRequests).set({ reason: "issue_execution_promoted", status: "claimed", runId: successor }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: successor, checkoutRunId: successor }).where(eq(issues.id, f.issueId));
    const { saved, issue, decision } = await f.finish();
    expect(saved).toMatchObject({ phase: "committed", failureCode: null });
    expect(decision).toMatchObject({ reasonCode: "governance_response_continuation_queued", decisionJson: { effects: [] } });
    expect(issue).toMatchObject({ status: "in_progress", executionRunId: successor, checkoutRunId: successor });
    expect(await f.wakes()).toMatchObject([{ id: wakeId, runId: successor }]);
  });

  it.each(["expired", "withdrawn", "dismissed", "other run", "other card", "wrong wake", "no wake", "cancelled wake", "unbound completed wake"])(
    "keeps the bounded repair without a live response: %s", async scenario => {
      const f = await park(true, false, scenario);
      if (scenario === "expired" || scenario === "withdrawn") {
        await db.update(issueThreadInteractions).set({ status: scenario === "expired" ? "expired" : "cancelled", resolvedAt: new Date() })
          .where(eq(issueThreadInteractions.id, f.cardId));
      } else {
        const wakeId = await f.resolve("answered");
        if (scenario === "dismissed") await db.update(issueThreadInteractions).set({ dismissedAt: new Date() }).where(eq(issueThreadInteractions.id, f.cardId));
        if (scenario === "wrong wake") await db.update(agentWakeupRequests).set({ payload: { ...(await f.wakes())[0]!.payload, interactionId: randomUUID() } })
          .where(eq(agentWakeupRequests.id, wakeId));
        if (scenario === "no wake") await db.delete(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
        if (scenario === "cancelled wake" || scenario === "unbound completed wake") await db.update(agentWakeupRequests)
          .set({ status: scenario === "cancelled wake" ? "cancelled" : "completed" }).where(eq(agentWakeupRequests.id, wakeId));
      }
      const { saved, decision } = await f.finish();
      expect(saved).toMatchObject({ phase: "retryable_failure", failureCode: "completion_evidence_incomplete" });
      expect(decision).toMatchObject({ reasonCode: "prior_status_preserved_no_live_path" });
    });
});
