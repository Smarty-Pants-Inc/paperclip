import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns,
  issueThreadInteractions, issues, nativeRunResults, statusDecisionEffects, statusDecisions, workAssessments,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "./heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A person answers the agent's question card while the asking run is finishing. The answer's own wake waits behind
// that run. When the run ends, its native status decision queues a same-agent continuation. Dispatched first, that
// continuation took the task, saw the answered card and answered it; then the answer's own wake ran and answered it
// a second time (one card answer, two replies).
suite("native status continuation behind a queued question answer", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-status-queued-answer-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "SQA",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Asker", role: "engineer", status: "active",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {} });
    // The agent's only slot stays busy on other work, so any run the dispatcher creates stays observable as queued.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress",
      assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running",
      invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: other!.id } });
  }, 60_000);

  // Each case uses its own task, so cases share no rows.
  afterAll(async () => { await heartbeatService(db).drainActiveRunExecutions(); await db?.$client.end(); await temporary?.cleanup(); });

  /** The asking run has ended; the task waits for its next turn. Optionally with the person's answer queued behind it. */
  async function taskAfterAskingRun(options: { queuedAnswer: boolean }) {
    const issueId = randomUUID(), sourceRunId = randomUUID(), cardId = randomUUID();
    const finishedAt = new Date(Date.now() - 5_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Pick a colour", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      invocationSource: "automation", triggerDetail: "system", startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
      completionContractId: contractId, contextSnapshot: { issueId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId: sourceRunId,
      contractId, resultId, triggerKind: "turn_finished", triggerActorCompanyId: companyId,
      priorIssueStatus: "in_progress", priorStatusVersion: 0, policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId: sourceRunId,
      assessmentId, decisionVersion: 1, policyVersion: "test", fromStatus: "in_progress", toStatus: "in_progress",
      reasonCode: "live_continuation_registered", decisionJson: {}, decisionDigest: decisionId, applicationState: "applied", appliedAt: new Date() });
    let answerWakeId: string | null = null;
    if (options.queuedAnswer) {
      await db.insert(issueThreadInteractions).values({ id: cardId, companyId, issueId, kind: "ask_user_questions",
        status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: agentId, sourceRunId,
        resolvedByUserId: userId, resolvedAt: new Date(finishedAt.getTime() - 3_000),
        payload: { questions: [{ id: "colour", prompt: "Pick a colour", selectionMode: "single",
          options: [{ id: "amber", label: "Amber" }, { id: "teal", label: "Teal" }] }] },
        result: { version: 1, answers: [{ questionId: "colour", optionIds: ["amber"] }] } });
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
        triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
        payload: { issueId, interactionId: cardId, interactionKind: "ask_user_questions", interactionStatus: "answered",
          sourceRunId, mutation: "interaction",
          // As question-response delivery records it (heartbeat.wakeup keeps the context here until promotion).
          _paperclipWakeContext: { issueId, taskId: issueId, interactionId: cardId, interactionKind: "ask_user_questions",
            interactionStatus: "answered", mutation: "interaction", sourceRunId, wakeReason: "issue_commented",
            source: "issue.interaction.respond" } },
        idempotencyKey: `question-response:${cardId}`, requestedByActorType: "user", requestedByActorId: userId,
      }).returning();
      answerWakeId = wake!.id;
    }
    // The asking run's native status decision: continue the same agent on this task.
    const [intent] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "issue_status_changed",
      payload: { issueId, taskId: issueId, nativeDecisionId: decisionId, continuationKind: "same_agent",
        _paperclipWakeContext: { issueId, taskId: issueId, source: "native_status_decision", continuationKind: "same_agent" } },
      requestedByActorType: "system", requestedByActorId: "native-status-committer",
      idempotencyKey: `native-status:${decisionId}:continuation`,
    }).returning();
    await db.insert(statusDecisionEffects).values({ companyId, issueId, decisionId, ordinal: 0,
      effectKind: "enqueue_continuation", targetType: "agent_wakeup_request", targetId: intent!.id,
      idempotencyKey: `native-status:${decisionId}:continuation`, payload: { continuationKind: "same_agent" },
      deliveryState: "delivered", deliveredAt: new Date() });
    return { issueId, sourceRunId, cardId, intentId: intent!.id, answerWakeId };
  }

  const statusRuns = (issueId: string) => db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
    sql`${heartbeatRuns.contextSnapshot}->>'source' = 'native_status_decision'`));
  const wake = async (id: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;

  it("lets the queued answer continue the task instead of starting a separate status run", async () => {
    const f = await taskAfterAskingRun({ queuedAnswer: true });
    await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId });
    expect(await statusRuns(f.issueId)).toEqual([]);
    expect(await wake(f.intentId)).toMatchObject({ status: "skipped", runId: null });
    // The answer keeps its own wake, which then carries it to the agent once.
    expect(await wake(f.answerWakeId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId, requestId: f.answerWakeId! });
    const next = await db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
      sql`${heartbeatRuns.id} <> ${f.sourceRunId}`));
    expect(next).toHaveLength(1);
    expect(next[0]!.context).toMatchObject({ interactionId: f.cardId, interactionStatus: "answered", source: "issue.interaction.respond" });
    expect((await wake(f.answerWakeId!)).runId).toBe(next[0]!.id);
  }, 60_000);

  it("still dispatches the status continuation when no answer is queued (control)", async () => {
    const f = await taskAfterAskingRun({ queuedAnswer: false });
    await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId });
    const dispatches = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${f.intentId}`)));
    expect(dispatches).toHaveLength(1);
    expect((await wake(f.intentId)).status).not.toBe("skipped");
  }, 60_000);
});
