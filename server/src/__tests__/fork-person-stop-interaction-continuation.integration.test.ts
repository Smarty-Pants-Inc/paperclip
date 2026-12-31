// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream recovery suites so upstream syncs merge cleanly (#26258)
import { randomUUID as id } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "./helpers/query-plan.js";
import { loadLatestInterruptionRuns } from "../services/task-interruption-loaders.js";
import {
  activityLog, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns as runs, issueComments, issueRecoveryActions, issues,
  issueThreadInteractions, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { stopQueuedRun } from "../services/person-stop-before-turn.js";
import { admitExplicitNativeContinuation } from "../services/explicit-native-continuation.js";
import { settleCancelledLegacyPreparation } from "../services/legacy-execution-recovery.js";
import { legacyControllerBootId } from "../services/legacy-controller-lease.js";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { activityService } from "../services/activity.js";

let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("person-stop-continuation-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

it("reads turn evidence only for unresolved Stop requests and only once per selected run", async () => {
  const companyId = id(), agentId = id();
  await db.insert(companies).values({ id: companyId, name: "Stop evidence", issuePrefix: `S${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer" });
  const stop = { requestedAt: "2026-01-01T00:00:00Z" };
  const cases = [
    { result: null, confirmed: false },
    { result: {}, confirmed: false },
    { result: { personStop: { requestedAt: " " } }, confirmed: false },
    { result: { personStop: { ...stop, pending: [] } }, confirmed: false },
    { result: { personStop: { ...stop, interrupt: { state: "acknowledged" } } }, confirmed: true },
    { result: { personStop: stop, personStopAttempts: [{ state: "acknowledged" }] }, confirmed: true },
    { result: { personStop: stop }, confirmed: true, event: "turn.interrupted" },
    { result: { personStop: stop }, confirmed: true, event: "item.completed" },
    { result: { personStop: stop }, confirmed: false, event: "item.completed" },
  ].map(item => ({ ...item, issueId: id(), runId: id() }));
  await db.insert(issues).values(cases.map(({ issueId }) => ({ id: issueId, companyId, title: "Review", status: "in_progress" })));
  await db.insert(runs).values(cases.map(({ issueId, runId, result }) => ({ id: runId, companyId, agentId,
    nativeIssueId: issueId, runtimeMode: "native", status: "succeeded", resultJson: result })));
  await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type)
    select company_id, id, agent_id, n, 'text.delta' from heartbeat_runs cross join generate_series(1, 200) n
    where company_id = ${companyId}`);
  for (const { runId, event, confirmed } of cases) {
    const payload = { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", runId,
      eventType: event, turnId: "turn", itemId: confirmed ? "turn:stopped" : "wrong:stopped",
      payload: { kind: "agentMessage", channel: "final", text: "Stopped." } } };
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, protocol_schema_version, payload)
      values (${companyId}, ${runId}, ${agentId}, 201, ${event ?? "turn.interrupted"}, 1, ${JSON.stringify(payload)}::jsonb)`);
  }
  const reader = createDb(database.connectionString, { maxConnections: 1 });
  try {
    const { queries, result } = await captureClientQueries(reader, () => loadLatestInterruptionRuns(reader, companyId,
      cases.map(item => item.issueId)));
    expect(result).toHaveLength(cases.length);
    for (const item of cases) expect(result.find(row => row.id === item.runId)?.confirmedPersonStop).toBe(item.confirmed);
    expect(queries).toHaveLength(1);
    const plan = await explainGenericPlanTree(reader, queries[0]!);
    const probes = flattenRawPlan(plan).filter(node => node["Relation Name"] === "heartbeat_run_events" && String(node.Alias).startsWith("stop_ev"));
    expect(probes.reduce((sum, node) => sum + Number(node["Actual Loops"]), 0)).toBeLessThanOrEqual(3);
  } finally {
    await reader.$client.end();
  }
});

/** A person answered the agent's question well over the recovery grace ago. A later run R1 of the task took the answer
 * (without its context naming the card) and ended; `stopped` gives R1 the mark a person's Stop of its turn leaves. The
 * recovery sweep then decides whether the answered card still needs an automatic continuation. */
async function afterAnsweredQuestion(input: { status: "in_progress" | "in_review"; stopped: boolean; contextNamesCard: boolean }) {
  const companyId = id(), issueId = id(), agentId = id(), userId = id(), r1 = id();
  const resolvedAt = new Date(Date.now() - 10 * 60_000), started = new Date(Date.now() - 5 * 60_000), ended = new Date(Date.now() - 60_000);
  await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: resolvedAt, updatedAt: resolvedAt });
  await db.insert(companies).values({ id: companyId, name: "Stop", issuePrefix: `S${companyId.slice(0, 5).toUpperCase()}`,
    defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Pi", role: "engineer", status: "idle", adapterType: "process",
    runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
  // The agent's one run slot is busy, so a continuation the sweep makes stays queued instead of executing.
  await db.insert(runs).values({ companyId, agentId, invocationSource: "automation", triggerDetail: "system", status: "running",
    startedAt: new Date(), contextSnapshot: { wakeReason: "busy_slot" } });
  // An in_review task with no review stage, as a governed response wait leaves it.
  await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: input.status, assigneeAgentId: agentId, responsibleUserId: userId });
  const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId,
    kind: "ask_user_questions", status: "answered", continuationPolicy: "wake_assignee", resolvedByUserId: userId, resolvedAt, updatedAt: resolvedAt,
    payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
    result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "WILLOW" }] } }).returning();
  // The mark of a Stop whose interrupt the provider acknowledged (no press still settling).
  const personStop = { userId, requestedAt: ended.toISOString(),
    interrupt: { companyId, turnId: id(), attemptId: id(), state: "acknowledged", settledAt: ended.toISOString() } };
  await db.insert(runs).values({ id: r1, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded",
    invocationSource: "issue", triggerDetail: "comment", createdAt: started, startedAt: started, finishedAt: ended, responsibleUserId: userId,
    contextSnapshot: { issueId, ...(input.contextNamesCard ? { interactionId: card.id } : { wakeCommentId: id() }) },
    resultJson: input.stopped ? { personStop } : {} });
  const result = await heartbeatService(db).reconcileStrandedAssignedIssues({ issueId });
  const continuations = (await db.select().from(runs).where(eq(runs.companyId, companyId)))
    .filter(run => (run.contextSnapshot as Record<string, unknown> | null)?.source === "issue.interaction_continuation_recovery")
    .map(run => ({ retryOfR1: run.retryOfRunId === r1 }));
  return { requeued: result.continuationRequeued, exempted: result.operatorCancelExempted, continuations };
}

describe("an answered question after a person's Stop", () => {
  it("in_review with no review stage: the Stop of the run that took the answer gets no automatic continuation", async () => {
    expect(await afterAnsweredQuestion({ status: "in_review", stopped: true, contextNamesCard: false }))
      .toEqual({ requeued: 0, exempted: 1, continuations: [] });
  });

  it("in_progress: the same Stop gets no automatic continuation", async () => {
    expect(await afterAnsweredQuestion({ status: "in_progress", stopped: true, contextNamesCard: false }))
      .toEqual({ requeued: 0, exempted: 1, continuations: [] });
  });

  it("in_review: a stopped run whose context names the card already consumed it", async () => {
    expect(await afterAnsweredQuestion({ status: "in_review", stopped: true, contextNamesCard: true }))
      .toEqual({ requeued: 0, exempted: 0, continuations: [] });
  });

  it("in_review without a Stop: an answer no run consumed still gets its continuation", async () => {
    expect(await afterAnsweredQuestion({ status: "in_review", stopped: false, contextNamesCard: false }))
      .toEqual({ requeued: 1, exempted: 0, continuations: [{ retryOfR1: true }] });
  });
});

describe("a message sent just after a startup Stop", () => {
  // A person presses Stop while their first chat message is still starting, then sends the next one. The stopped run is
  // already cancelled, but the controller that owned it is still unwinding: the terminal write recorded a reconciliation
  // hold, and the controller settles it as "stopped before its adapter started" only when its own cleanup ends. A message
  // that arrives in that window must wait for that settlement, not be told that Retry cannot continue.
  async function seedStartupStop(controller: "unwinding" | "gone") {
    const companyId = id(), agentId = id(), issueId = id(), runId = id();
    const commentId = id();
    const now = Date.now(), stopAt = new Date(now - 2_000), finishedAt = new Date(now - 1_500);
    await db.insert(companies).values({ id: companyId, name: "Startup stop", defaultResponsibleUserId: "board",
      issuePrefix: "S" + companyId.replaceAll("-", "").slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "general",
      adapterType: "paperclip_runner", status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_review",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "board", conversationState: "waiting" });
    // The run was stopped during startup: its runtime never resolved, so it is still a legacy row.
    await db.insert(runs).values({ id: runId, companyId, agentId, issueId, runtimeMode: "legacy",
      status: "cancelled", errorCode: "cancelled", startedAt: new Date(now - 2_500), finishedAt,
      contextSnapshot: { issueId }, executionStage: "preparing",
      controllerBootId: legacyControllerBootId,
      controllerLeaseExpiresAt: controller === "unwinding" ? new Date(now + 60_000) : new Date(now - 1_000),
      resultJson: { stopReason: "cancelled", cancellation: { source: "operator", expected: true,
        initiator: { type: "user", userId: "board" }, reason: "Stopped", recordedAt: stopAt.toISOString() } } });
    // The terminal write's automatic disposition: an unknown-outcome hold on the stopped run.
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`, status: "active",
      ownerType: "board", nextAction: "Check the stopped run.", evidence: { runId } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user",
      authorUserId: "board", body: "Second message", createdAt: new Date(now - 1_000) });
    return { companyId, agentId, issueId, runId, commentId };
  }

  async function admitMessage(f: Awaited<ReturnType<typeof seedStartupStop>>) {
    const reasons: string[] = [];
    const admitted = await admitExplicitNativeContinuation({ db, companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, actorType: "user", actorId: "board", reason: "issue_commented", commentId: f.commentId,
      successorRunId: id(), dryRun: true, onBlocked: reason => { reasons.push(reason); } });
    return { admitted, reasons };
  }

  it("waits for the stopped run's controller instead of saying Retry can't continue", async () => {
    const f = await seedStartupStop("unwinding");
    expect((await admitMessage(f)).reasons).toEqual(["execution_settling"]);

    // The controller settles the never-dispatched preparation: the hold is a false positive and the message continues.
    const [run] = await db.select().from(runs).where(eq(runs.id, f.runId));
    expect(await settleCancelledLegacyPreparation(db, { run, providerDispatchStarted: false })).not.toBeNull();
    await db.update(runs).set({ executionStage: "settled", controllerLeaseExpiresAt: null })
      .where(eq(runs.id, f.runId));
    const after = await admitMessage(f);
    expect(after.reasons).not.toContain("previous_execution_unverified");
    expect(after.reasons).not.toContain("execution_settling");
  });

  it.each(["failed", "provider_cancellation", "dispatched_stop"] as const)(
    "keeps the usual verdict for a %s legacy ending its controller is still unwinding", async ending => {
      const f = await seedStartupStop("unwinding");
      const [run] = await db.select().from(runs).where(eq(runs.id, f.runId));
      await db.update(runs).set(ending === "failed"
        ? { status: "failed", errorCode: "adapter_failed", resultJson: { stopReason: "adapter_failed" } }
        : ending === "provider_cancellation"
          ? { resultJson: { stopReason: "cancelled", cancellation: { source: "provider", expected: false,
            initiator: { type: "provider" }, reason: "Provider stopped" } } }
          // The person's Stop came after the adapter was handed the turn: a process ran.
          : { executionStage: "dispatching", processPid: 999_999, processStartedAt: run.startedAt })
        .where(eq(runs.id, f.runId));
      const before = await admitMessage(f);
      expect(before.reasons).not.toContain("execution_settling");
      expect(before.admitted).toBeNull();
    });

  it("still says it can't confirm the stop once no controller owns the stopped run", async () => {
    const f = await seedStartupStop("gone");
    expect((await admitMessage(f)).reasons).toEqual(["previous_execution_unverified"]);
  });
});

// After a reload, a chat reads the runs its person messages started, so a turn whose run wrote no comment
// (a person-stopped turn, or one that only asked a question) is still drawn.
describe("a task's runs read by the comments that started them", () => {
  it("returns only the task's runs whose wake or context comment is listed", async () => {
    const companyId = id(), agentId = id(), chatId = id(), otherId = id();
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values([{ id: chatId, companyId, title: "Chat" }, { id: otherId, companyId, title: "Other" }]);
    const [woken, commented, batched, later] = [id(), id(), id(), id()];
    const run = (issueId: string, contextSnapshot: Record<string, unknown>, second: number) => ({
      companyId, agentId, issueId, status: "succeeded", contextSnapshot, createdAt: new Date(Date.UTC(2020, 0, 1, 0, 0, second)),
    });
    const [byWake, byComment, byBatch] = await db.insert(runs).values([
      run(chatId, { wakeCommentId: woken }, 1), run(chatId, { commentId: commented }, 2), run(chatId, { wakeCommentIds: [batched] }, 3),
      run(chatId, { wakeCommentId: later }, 4), run(chatId, {}, 5), run(otherId, { wakeCommentId: woken }, 6),
    ]).returning();
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", companyIds: [companyId], userId: "viewer" };
      next();
    });
    app.use("/api", activityRoutes(db));
    app.use(errorHandler);
    const url = `/api/issues/${chatId}/runs`;
    const response = await request(app).get(url).query({ requestCommentIds: [woken, commented, batched].join(",") }).expect(200);
    expect(response.body.map((row: { runId: string }) => row.runId)).toEqual([byBatch!.id, byComment!.id, byWake!.id]);
    await request(app).get(url).query({ requestCommentIds: "not-a-uuid" }).expect(400);
  });
});

// A parent's run that creates a child task writes the child's creation activity. The child's page must not draw
// that parent run as the child's own turn; the child's own runs and older activity-only runs still show.
describe("a task's runs exclude another task's run that only wrote this task's activity", () => {
  it("lists the child's own and older activity-only runs, never the parent run that created it", async () => {
    const companyId = id(), agentId = id(), parentId = id(), childId = id();
    await db.insert(companies).values({ id: companyId, name: "Swatch", issuePrefix: `S${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values([{ id: parentId, companyId, title: "Swatch work" },
      { id: childId, companyId, parentId, title: "Review the swatch", status: "backlog" }]);
    const at = (second: number) => new Date(Date.UTC(2020, 0, 1, 0, 0, second));
    const [parentRun, olderRun, childRun] = await db.insert(runs).values([
      { companyId, agentId, issueId: parentId, status: "succeeded", contextSnapshot: { issueId: parentId }, createdAt: at(1) },
      { companyId, agentId, status: "succeeded", contextSnapshot: {}, createdAt: at(2) },
      { companyId, agentId, issueId: childId, status: "succeeded", contextSnapshot: { issueId: childId }, createdAt: at(3) },
    ]).returning();
    await db.insert(activityLog).values([
      { companyId, actorType: "agent", actorId: agentId, agentId, runId: parentRun!.id, action: "issue.created",
        entityType: "issue", entityId: childId, details: { parentId } },
      { companyId, actorType: "agent", actorId: agentId, agentId, runId: olderRun!.id, action: "issue.updated",
        entityType: "issue", entityId: childId, details: {} },
    ]);
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", companyIds: [companyId], userId: "viewer" };
      next();
    });
    app.use("/api", activityRoutes(db));
    app.use(errorHandler);
    const runIds = async (issueId: string) =>
      (await request(app).get(`/api/issues/${issueId}/runs`).expect(200)).body.map((row: { runId: string }) => row.runId);
    expect(await runIds(childId)).toEqual([childRun!.id, olderRun!.id]);
    expect(await runIds(parentId)).toEqual([parentRun!.id]);
  });

  // The multi-task chat bootstrap reads each task's newest two runs in one statement. Ownership applies before
  // each limit: a newer parent run must neither show on the child nor push the child's older unbound run out.
  it("keeps the same ownership in the multi-task read, before its per-task limit", async () => {
    const companyId = id(), agentId = id(), parentId = id(), childId = id();
    await db.insert(companies).values({ id: companyId, name: "Swatch", issuePrefix: `S${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values([{ id: parentId, companyId, title: "Swatch work" },
      { id: childId, companyId, parentId, title: "Review the swatch", status: "backlog" }]);
    const at = (second: number) => new Date(Date.UTC(2020, 0, 1, 0, 0, second));
    const [olderRun, childRun, parentRun, nativeParentRun] = await db.insert(runs).values([
      { companyId, agentId, status: "succeeded", contextSnapshot: {}, createdAt: at(1) },
      { companyId, agentId, issueId: childId, status: "succeeded", contextSnapshot: { issueId: childId }, createdAt: at(2) },
      { companyId, agentId, issueId: parentId, status: "succeeded", contextSnapshot: { issueId: parentId }, createdAt: at(3) },
      // A native run whose own task is the parent is the parent's run, not the child's.
      { companyId, agentId, issueId: childId, nativeIssueId: parentId, status: "succeeded", contextSnapshot: { issueId: parentId }, createdAt: at(4) },
    ]).returning();
    await db.insert(activityLog).values([
      { companyId, actorType: "agent", actorId: agentId, agentId, runId: olderRun!.id, action: "issue.updated",
        entityType: "issue", entityId: childId, details: {} },
      { companyId, actorType: "agent", actorId: agentId, agentId, runId: parentRun!.id, action: "issue.updated",
        entityType: "issue", entityId: childId, details: { parentId } },
    ]);
    const svc = activityService(db);
    const ids = (rows: ReadonlyArray<{ runId: string }> | undefined) => (rows ?? []).map((row) => row.runId);
    for (const conversationIssueIds of [undefined, new Set<string>()]) {
      const byIssue = await svc.runsForIssues(companyId, [childId, parentId], "viewer", 2, { skipLivenessBackfill: true, conversationIssueIds });
      expect(ids(byIssue.get(childId))).toEqual([childRun!.id, olderRun!.id]);
      expect(ids(byIssue.get(parentId))).toEqual([nativeParentRun!.id, parentRun!.id]);
    }
    // The single-task read agrees.
    expect(ids(await svc.runsForIssue(companyId, childId, "viewer", 2, undefined, { skipLivenessBackfill: true }))).toEqual([childRun!.id, olderRun!.id]);
  });
});

// A person presses Stop while their message's run still waits in line. The Stop's request reads the run as waiting;
// the run may start before the Stop writes which messages go back to the box. Either way the message must go back.
// A run that something else ended in the meantime keeps its own settlement, and its message is not handed back.
describe("a Stop of a run read as waiting in line", () => {
  type Meanwhile = "still_waiting" | "started" | "cancelled_for_retry" | "budget_cancelled" | "budget_fenced_running";
  async function stoppedWhileQueued(meanwhile: Meanwhile) {
    const companyId = id(), userId = id(), agentId = id(), issueId = id(), runId = id();
    const sentAt = new Date(Date.now() - 2_000);
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: sentAt, updatedAt: sentAt });
    await db.insert(companies).values({ id: companyId, name: "Queue", issuePrefix: `Q${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi", role: "engineer", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", assigneeAgentId: agentId });
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user",
      body: "reply with the single word KILO", createdAt: sentAt }).returning();
    const context = { issueId, wakeCommentId: message!.id, wakeCommentIds: [message!.id] };
    await db.insert(runs).values({ id: runId, companyId, agentId, issueId, status: "queued", invocationSource: "on_demand", contextSnapshot: context });
    // What the Stop's request read before anything else touched the run.
    const [read] = await db.select().from(runs).where(eq(runs.id, runId));
    const budgetCancellation = { requestedAt: new Date().toISOString(), errorCode: "budget_paused",
      budgetEnforcement: { companyId, scopeType: "company", scopeId: companyId } };
    if (meanwhile === "started") {
      // The run starts before the Stop records anything: no process and no turn yet.
      await db.update(runs).set({ status: "running", startedAt: new Date() }).where(eq(runs.id, runId));
    } else if (meanwhile === "cancelled_for_retry") {
      // Contention cancels the run before dispatch and hands its message to a retry, which now owns it.
      await db.update(runs).set({ status: "cancelled", finishedAt: new Date() }).where(eq(runs.id, runId));
      await db.insert(runs).values({ companyId, agentId, issueId, status: "queued", invocationSource: "automation",
        retryOfRunId: runId, contextSnapshot: context });
    } else if (meanwhile === "budget_cancelled") {
      await db.update(runs).set({ status: "cancelled", finishedAt: new Date(),
        resultJson: { startupCancellation: budgetCancellation } }).where(eq(runs.id, runId));
    } else if (meanwhile === "budget_fenced_running") {
      // A budget pause fences the started run before it delivers the cancellation.
      await db.update(runs).set({ status: "running", startedAt: new Date(),
        resultJson: { startupCancellation: budgetCancellation } }).where(eq(runs.id, runId));
    }
    await stopQueuedRun(db, read!, { pressedAt: new Date().toISOString(), userId });
    const [after] = await db.select().from(runs).where(eq(runs.id, runId));
    const result = (after!.resultJson ?? {}) as { personStop?: { returned?: string[] }; startupCancellation?: unknown };
    return { messageId: message!.id, returned: result.personStop?.returned, startupCancellation: result.startupCancellation, budgetCancellation };
  }

  it("returns the message when the run is still waiting", async () => {
    const { messageId, returned } = await stoppedWhileQueued("still_waiting");
    expect(returned).toEqual([messageId]);
  });

  it("returns the message when the run started while the Stop was handled", async () => {
    const { messageId, returned } = await stoppedWhileQueued("started");
    expect(returned).toEqual([messageId]);
  });

  it("does not hand back a message that a retry of the cancelled run now owns", async () => {
    const { returned } = await stoppedWhileQueued("cancelled_for_retry");
    expect(returned).toBeUndefined();
  });

  it.each(["budget_cancelled", "budget_fenced_running"] as const)("keeps a budget pause's own cancellation record: %s", async (meanwhile) => {
    const { returned, startupCancellation, budgetCancellation } = await stoppedWhileQueued(meanwhile);
    expect(returned).toBeUndefined();
    expect(startupCancellation).toEqual(budgetCancellation);
  });
});

// After a person's Stop gave a run's message back, nothing may retry that run automatically: a retry copies the
// run's input and could deliver the message the person now holds in their box.
describe("an automatic retry of a run a person stopped", () => {
  async function failedRun(personStopped: boolean) {
    const companyId = id(), agentId = id(), runId = id(), now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Retry", issuePrefix: `R${companyId.slice(0, 5).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: "responsible-user" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "active", adapterType: "codex_local",
      adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(runs).values({ id: runId, companyId, agentId, invocationSource: "assignment", status: "failed",
      error: "the runner exited", errorCode: "native_runner_process_exited", finishedAt: now, scheduledRetryAttempt: 0,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        ...(personStopped ? { personStop: { requestedAt: now.toISOString(), userId: "person", returned: [id()] } } : {}) },
      contextSnapshot: { issueId: id(), wakeReason: "issue_assigned" }, updatedAt: now, createdAt: now });
    const result = await heartbeatService(db).scheduleBoundedRetry(runId, { now, random: () => 0 });
    const successors = await db.select().from(runs).where(eq(runs.retryOfRunId, runId));
    return { outcome: result?.outcome, successors: successors.length };
  }

  it("schedules the usual retry when no person stopped the run", async () => {
    expect(await failedRun(false)).toEqual({ outcome: "scheduled", successors: 1 });
  });

  it("creates no successor once a person's Stop is recorded on the run", async () => {
    expect(await failedRun(true)).toEqual({ outcome: "not_scheduled", successors: 0 });
  });
});
