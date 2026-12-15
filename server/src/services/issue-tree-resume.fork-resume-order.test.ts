// test-budget:allow-standalone-db: fork-only caught RED; the owning admission suites are upstream files that fork cases may not extend
// Fork-only. A task Pause stops #1's live Pi turn, the agent is paused too, and the person resumes the task
// first. The restart for #1 waits for the agent. Meanwhile the person sends #2 on the task, which is saved
// behind the paused agent. When the agent is resumed and the restart sweep admits #1's restart, it takes in
// #2 as well. The run must get both in saved order, [#1, #2], with #2 as the latest message.
//
// The hold, its release, the queue, the sweep and the admission are the production code on a real database.
// Pi and the runner are outside this process: the stopped turn's end is saved as the server stored it.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { deliverPendingPauseResumes, resumePauseInterruptedWork } from "./issue-tree-resume.js";
import { heartbeatService } from "./heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./heartbeat/run-admission.js";
import { nativeFinalReplyKey } from "./heartbeat-run-summary.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Resume's restart keeps saved order with a message sent while it waited", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("resume-order-");
    db = createDb(database.connectionString);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  const event = (f: { companyId: string; agentId: string; runId: string; turnId: string }, seq: number, eventType: string,
    payload: Record<string, unknown>, createdAt: Date, itemId?: string) => {
    const sourceEventId = `runner-instance:${f.runId}:${seq}`;
    return { companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq, eventType, sourceInstanceId: "runner-instance",
      sourceEventId, sourceSeq: seq, protocolSchemaVersion: 1, createdAt,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, sourceKind: "runner", sourceEventId,
        runId: f.runId, turnId: f.turnId, ...(itemId ? { itemId } : {}), payload } } };
  };

  it("task-first Resume, #2 sent while #1's restart waits for the agent: the run gets [#1, #2], #2 latest", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), wakeId = randomUUID(), first = randomUUID(), turnId = randomUUID();
    const f = { companyId, agentId, runId, turnId };
    const t0 = new Date(Date.now() - 60_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: t0, updatedAt: t0 });
    await db.insert(companies).values({ id: companyId, name: "Resume order", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "TEST a long command", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    // #1 and the live Pi turn working on it.
    await db.insert(issueComments).values({ id: first, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "#1: run sleep 45; echo ONE.", clientRequestId: randomUUID(), createdAt: at(0), updatedAt: at(0) });
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "issue", triggerDetail: "comment",
      reason: "issue_commented", status: "completed", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `conversation-comment:${first}`, payload: { issueId, commentId: first,
        _paperclipWakeContext: { issueId, wakeCommentId: first, wakeCommentIds: [first] } }, createdAt: at(50), updatedAt: at(50) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "automation",
      runtimeMode: "native", runtimeModeResolvedAt: at(200), runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      nativeIssueId: issueId, wakeupRequestId: wakeId, responsibleUserId: userId,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: first, wakeCommentIds: [first] },
      createdAt: at(100), startedAt: at(200) });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: at(200) }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRunEvents).values(event(f, 1, "turn.started", { status: "inProgress" }, at(15_000)));

    // The person's task Pause stops the turn; Pi's "Stopped." is saved as the run's reply.
    const tree = issueTreeControlService(db);
    const { hold } = await tree.createHold(companyId, issueId, {
      mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" },
      actor: { actorType: "user", actorId: userId, userId },
    });
    await tree.cancelUnclaimedWakeupsForTree(companyId, issueId, "Cancelled because an active subtree pause hold was created");
    const now = Date.now(), after = (ms: number) => new Date(now + ms), itemId = `${turnId}:stopped`;
    const stopEvent = event(f, 3, "item.completed", { item: { id: itemId, type: "agentMessage", phase: "final_answer",
      status: "completed", channel: "final" }, kind: "agentMessage", text: "Stopped.", channel: "final", providerPhase: "final_answer" },
    after(20), itemId);
    await db.insert(heartbeatRunEvents).values([
      event(f, 2, "item.completed", { kind: "interrupt_acknowledgement", reason: "person_stop", status: "acknowledged" },
        after(10), `${turnId}:interrupt:1`),
      stopEvent,
      event(f, 4, "turn.completed", { error: null, status: "completed" }, after(30)),
    ]);
    const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
      onBehalfOfUserId: userId, createdByRunId: runId, body: "Stopped.", clientRequestId: nativeFinalReplyKey(runId, itemId),
      createdAt: after(60), updatedAt: after(60) }).returning();
    const personStop = { requestedAt: after(0).toISOString(), userId, interrupt: { state: "acknowledged", turnId,
      attemptId: randomUUID(), companyId, dispatchedAt: after(5).toISOString(), settledAt: after(10).toISOString() } };
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: after(50), livenessState: "advanced",
      issueCommentStatus: "satisfied", issueCommentSatisfiedByCommentId: reply!.id,
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ personStop,
        treeHoldTurnStop: { holdId: hold.id, stoppedAt: after(0).toISOString() }, stopReason: "completed",
        presentationDecision: { schema: "paperclip.run_presentation_decision.v1", commentId: reply!.id,
          reasonCodes: ["latest_non_empty_completed_final_agent_message", "resolved_response_materialized"],
          chosenSource: "final_agent_message", commentAction: "create", sourceEventId: stopEvent.sourceEventId,
          resolverVersion: "2", activityDisposition: "collapse" } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));

    // The agent is paused too; the person resumes the task first. #1's restart is refused and waits, pending.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await tree.releaseHold(companyId, issueId, hold.id, { actor: { actorType: "user", actorId: userId, userId } });
    const wakeup = (id: string, opts: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1]) =>
      heartbeatService(db).wakeup(id, opts);
    await resumePauseInterruptedWork(db, { companyId, issueIds: [issueId], actor: { actorType: "user", actorId: userId },
      suppressedByHoldId: hold.id, rootIssueId: issueId, wakeup });

    // #2 on the reopened task, by the comment route's wake; the paused agent's queue saves it.
    const second = randomUUID();
    await db.insert(issueComments).values({ id: second, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "#2: also reply TWO.", clientRequestId: randomUUID(), createdAt: after(1_000), updatedAt: after(1_000) });
    await wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId: second, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId, taskId: issueId, commentId: second, wakeCommentId: second, source: "issue.comment",
        wakeReason: "issue_commented" } }).catch(() => null);
    const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")));
    expect(saved, "#2 is saved behind the paused agent").toBeTruthy();

    // The agent is resumed and the restart sweep admits #1's restart first; it takes #2 in.
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    const [restart] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${runId}`), eq(agentWakeupRequests.status, "queued")));
    expect(restart?.runId, "one live restart").toBeTruthy();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, restart!.runId!));
    const context = run!.contextSnapshot as Record<string, unknown>;
    expect(context.wakeCommentIds, "both messages, each once, in saved order").toEqual([first, second]);
    expect(context.wakeCommentId, "the latest is #2").toBe(second);
    expect(context.commentId).toBe(second);
    expect(context.carriedQuestionCommentIds, "#1 is still named as owed").toEqual([first]);
    const [adopted] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved!.id));
    expect(adopted).toMatchObject({ status: "coalesced", runId: run!.id });
  }, 60_000);
});
