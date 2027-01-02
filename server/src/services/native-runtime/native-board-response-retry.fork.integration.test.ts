// test-budget:allow-standalone-db: Exercise the native status transaction on the same database as its system retry chain.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, completionContracts, createDb, heartbeatRuns,
  issueApprovals, issueComments, issues, issueThreadInteractions, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpEvent, PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { issueService } from "../issues.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

// The system retries preparation, not the person's identity. The copied wake
// context is identical even in cases that must not publish an answer.
describe("Board answer after interrupted preparation", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), userId = "board-user";
  const answer = "The report is ready.";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("board-retry-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Reporter", email: "report@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Board replies", issuePrefix: "BRP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reporter", adapterType: "paperclip_runner", status: "running" });
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function attempt(scenario: string, final = answer) {
    const issueId = randomUUID(), contractId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    const commentId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Report", status: "in_progress", assigneeAgentId: agentId,
      hiddenAt: scenario === "hidden" ? new Date() : null });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "standalone-v1", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Report", criteria: [{ id: "objective", requirement: "Report" }] },
      canonicalSha256: "board-contract", createdByActorType: "system", createdByActorId: "test" });
    const asked = new Date(Date.now() - 60_000);
    const agentWake = scenario === "agent";
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, body: "Is the report ready?",
      authorType: agentWake ? "agent" : "user", authorAgentId: agentWake ? agentId : null, authorUserId: agentWake ? null : userId,
      ...(scenario === "external" ? { metadata: { version: 1 as const, sourceChannel: "slack" as const, sections: [] } } : {}),
      ...(scenario === "derived" ? { derivedAuthorAgentId: agentId } : {}),
      createdAt: asked, updatedAt: scenario === "edited" ? new Date() : asked, deletedAt: scenario === "deleted" ? new Date() : null });
    const hops = scenario === "direct" ? 0 : scenario === "over cap" ? 13
      : ["two retries", "mixed lane", "gap"].includes(scenario) ? 2 : 1;
    const otherIssue = scenario === "wrong task" ? (await db.insert(issues).values({ companyId, title: "Other" }).returning())[0] : null;
    let parent: string | null = null;
    for (let index = 0; index <= hops; index++) {
      const id = randomUUID(), wakeId = randomUUID(), last = index === hops;
      const reason = scenario === "other lane" || (scenario === "mixed lane" && !last)
        ? "provider_overloaded" : "interrupted_preparation";
      const task = otherIssue && !last ? otherIssue.id : issueId;
      const attempt = scenario === "gap" && last ? index + 1 : index;
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId: task, runtimeMode: "native", nativeIssueId: task,
        nativeSessionId: sessionId, responsibleUserId: userId, runnerInstanceId: last ? runnerId : randomUUID(),
        completionContractId: contractId, completionContractSha256: "board-contract", status: last ? "succeeded" : "failed",
        startedAt: new Date(Date.now() - 30_000 + index * 1000), finishedAt: new Date(Date.now() - 29_500 + index * 1000),
        retryOfRunId: scenario === "no parent" ? null : parent, scheduledRetryReason: parent ? reason : null,
        scheduledRetryAttempt: attempt, errorCode: last ? null : "adapter_failed",
        resultJson: last ? null : { executionRecovery: { kind: "bootstrap", providerWorkStarted: scenario === "provider started" },
          ...(scenario === "revoked" ? { freshContinuationSupersededAt: asked.toISOString() } : {}),
          ...(scenario === "Stop" ? { personStop: { requestedAt: asked.toISOString() } } : {}) },
        contextSnapshot: { issueId, source: "issue.comment.reopen", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } });
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, runId: id, source: "automation",
        reason: "issue_reopened_via_comment", triggerDetail: "system", status: last ? "claimed" : "failed",
        requestedByActorType: parent ? "system" : agentWake ? "agent" : "user",
        requestedByActorId: parent ? (scenario === "system with user" ? userId : null)
          : agentWake ? agentId : scenario === "wrong actor" ? "someone-else" : userId,
        payload: parent ? { issueId, retryOfRunId: scenario === "wrong link" ? randomUUID() : parent,
          retryReason: scenario === "wrong reason" ? "other" : reason,
          scheduledRetryAttempt: scenario === "wrong attempt" ? attempt + 1 : attempt }
          : scenario === "no comment binding" ? { issueId } : { issueId, commentId } });
      await db.update(heartbeatRuns).set({ wakeupRequestId: wakeId }).where(eq(heartbeatRuns.id, id));
      parent = id;
    }
    const runId = parent!;
    if (scenario === "new input") await db.insert(issueComments).values({ companyId, issueId,
      authorType: "user", authorUserId: userId, body: "Use the updated numbers instead." });
    if (scenario === "approval") {
      const [approval] = await db.insert(approvals).values({ companyId, type: "hire_agent", status: "pending", payload: {} }).returning();
      await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval.id });
    }
    if (scenario === "card") await db.insert(issueThreadInteractions).values({ companyId, issueId,
      kind: "ask_user_questions", status: "pending", sourceRunId: runId, createdByAgentId: agentId,
      payload: { version: 1, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
        options: [{ id: "pdf", label: "PDF" }] }] } });
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId,
      completionContractId: contractId, completionContractSha256: "board-contract", sourceInstanceId: runnerId,
      controlPlaneSourceInstanceId: "board-control" });
    await port.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
    // The turn answers a newer message, as its report says. Then the person deletes that message.
    let newerId: string | null = null;
    if (scenario === "newer one answered, then deleted") {
      const [newer] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "And the appendix?" }).returning();
      newerId = newer!.id;
      await issueService(db).tombstoneComment(newerId, { actorType: "user", userId });
    }
    const result: PrpStructuredRunResult = { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded",
      summary: hops ? "Wait for a response." : final, evidence: newerId ? [{ ref: `comment:${newerId}` }] : [], verification: [], attentionRequests: [],
      continuation: { kind: "response_wake", summary: "Await a reply", idempotencyKey: `wait-${runId}` } };
    const event = (seq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
      schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerId,
      sourceSeq: seq, sourceEventId: `${runId}:${seq}`, runId, normalizedSessionId: sessionId, turnId: "turn-1",
      priority: 0, emittedAt: new Date().toISOString(), eventType, payload });
    await port.appendEvent(event(1, "run.result.proposed", { ...result }));
    if (scenario !== "no final") await port.appendEvent({ ...event(2, "item.completed", { kind: "agentMessage",
      channel: scenario === "commentary" ? "progress" : "final",
      text: scenario === "structured only" ? JSON.stringify(result) : final }),
      ...(scenario === "wrong turn" ? { turnId: "other-turn" } : {}) });
    if (newerId) await port.appendEvent(event(3, "run.result.accepted", { result }));
    await port.completeRun({ turnId: "turn-1", result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" }, callerResultId: `${runId}:result` });
    if (scenario === "changed contract") await db.update(completionContracts).set({ canonicalSha256: "changed" })
      .where(eq(completionContracts.id, contractId));
    return { runId, issueId, commentId };
  }

  const before = "```python\nif ready:\n    prepare()\nsend()\n```";
  const corrected = "```python\nif ready:\n    prepare()\n    send()\n```";
  it.each([
    ["direct", before, corrected, false],
    ["retry", before, corrected, false],
    ["retry", corrected.replaceAll("\n", "  \r\n"), corrected, true],
    ["retry", before.replaceAll("```", "~~~"), corrected.replaceAll("```", "~~~"), false],
    ["direct", "    if ready:\n        prepare()\n    send()", "    if ready:\n        prepare()\n        send()", false],
    ["retry", "Ready.\n", "Ready.", true],
    ["direct", "Ready.\n", "Ready.", true],
    ["retry", "\r\n  Report:  \r\n\tReady. \r\n", "Report:\nReady.", true],
    ["retry", "Ready.", "Ready.", true],
    ["retry", "Not ready.", "Ready.", false],
    ["retry", "A  B", "A B", false],
    ["direct", "One\n\nTwo", "One\nTwo", false],
  ] as const)("keeps the agent's own post byte-for-byte: %s %j then %j", async (lane, posted, final, same) => {
    const { runId, issueId } = await attempt(lane, final);
    const original = await issueService(db).addComment(issueId, posted, { agentId, runId });
    expect(original.body).toBe(posted);
    for (let pass = 0; pass < 2; pass++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const replies = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, runId));
      expect(replies.find(row => row.id === original.id)?.body).toBe(posted);
      expect(replies.map(row => row.body).sort()).toEqual(same ? [posted] : [posted, final].sort());
    }
  });

  it.each(["direct", "retry", "hidden", "commentary", "external"])("keeps the answer on its own task and the wait with its original actor: %s", async scenario => {
    const label = `Report ${randomUUID()}`;
    const { runId, issueId } = await attempt(scenario, `${label}: TOKEN=ab`);
    const direct = scenario === "direct";
    const publish = direct || scenario === "retry";
    let firstReplyId: string | undefined;
    for (let pass = 0; pass < 2; pass++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId));
      expect(wake).toMatchObject({ source: "automation", requestedByActorType: direct ? "user" : "system", requestedByActorId: direct ? userId : null });
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
      expect(decision?.reasonCode).toBe(direct ? "board_response_waiting" : "response_wake_waiting_for_input");
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(task).toMatchObject({ assigneeAgentId: agentId, status: "in_progress", visibility: "open" });
      expect(Boolean(task?.hiddenAt)).toBe(scenario === "hidden");
      const activity = await db.select().from(activityLog).where(eq(activityLog.companyId, companyId));
      expect(activity.some(row => row.runId === runId)).toBe(true);
      expect(JSON.stringify(activity)).not.toContain(label);
      const replies = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId),
        sql`(${issueComments.createdByRunId} = ${runId} or ${issueComments.body} like ${`%${label}%`})`));
      expect.soft(replies).toHaveLength(publish ? 1 : 0);
      if (publish && replies.length) {
        expect(replies[0]).toMatchObject({ companyId, issueId, createdByRunId: runId, authorType: "agent", authorAgentId: agentId,
          authorUserId: null, onBehalfOfUserId: userId, body: `${label}: TOKEN=***REDACTED***` });
        if (!pass) firstReplyId = replies[0]!.id;
        else expect(replies[0]!.id).toBe(firstReplyId);
      }
    }
  });

  it("rolls a reply back with the status transaction, then publishes once", async () => {
    const { runId } = await attempt("retry");
    const finalize = { db, runId, workspaceFinalizeStatus: "succeeded" as const, projectRunStatus: true };
    const failed = await finalizeNativeRun({ ...finalize, failpoint: "status_projection" });
    expect(failed.phase).toBe("retryable_failure");
    const replies = () => db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.createdByRunId, runId));
    expect(await replies()).toEqual([]);
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
    await finalizeNativeRun(finalize);
    expect(await replies()).toEqual([{ body: answer }]);
  });

  it.each(["direct", "retry", "two retries", "agent", "no parent", "wrong actor", "no comment binding", "other lane",
    "provider started", "edited", "deleted", "new input", "newer one answered, then deleted", "Stop", "revoked", "card", "no final", "structured only",
    "wrong turn", "mixed lane", "gap", "wrong link", "wrong reason", "wrong attempt", "wrong task", "system with user",
    "over cap", "derived", "external", "approval", "changed contract",
  ])("publishes only an authorized answer: %s", async scenario => {
    const { runId, issueId, commentId } = await attempt(scenario);
    const publish = ["direct", "retry", "two retries"].includes(scenario);
    for (let pass = 0; pass < 2; pass++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
      expect(decision).toBeTruthy();
      const replies = await db.select({ body: issueComments.body }).from(issueComments).where(and(
        eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId), eq(issueComments.authorAgentId, agentId)));
      expect(replies, `${scenario}: ${decision.reasonCode}`).toEqual(publish ? [{ body: answer }] : []);
      if (scenario === "direct") expect(decision).toMatchObject({ reasonCode: "board_response_waiting", decisionJson: {
        boardResponseWait: { runId, sourceCommentId: commentId, sourceUserId: userId } } });
      else if (scenario !== "card" && scenario !== "approval") expect(decision.reasonCode).toBe("response_wake_waiting_for_input");
    }
    expect(await db.execute(sql`select id from heartbeat_runs where issue_id = ${issueId} and status in ('running', 'queued')`)).toHaveLength(0);
  });
});
