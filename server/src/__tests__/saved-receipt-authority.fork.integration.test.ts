import { randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { PERSON_BLOCK_WAIT } from "../services/native-runtime/person-block.fork.js";
import { heartbeatService } from "../services/heartbeat.js";
import { HELD_BY_PERSON } from "../services/person-set-aside.fork.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { setupDeferredReceiptSuite, waitForReal } from "./helpers/deferred-execution-receipt-harness.js";

const orders = ["answer first", "comment first", "dependency"] as const;
const stages = ["before promotion", "queued", "before checkout", "before dispatch"] as const;
const changes = ["Stop", "board block", "blocked resolution"] as const;
const descriptor = { owner: "board", action: "Wait for sign-off" };

describe("authority for a saved recovery request", () => {
  const ctx = setupDeferredReceiptSuite();
  beforeAll(() => closeProcessRunAdmission());
  afterAll(() => resetProcessRunAdmissionForTests());

  async function fixture(order: typeof orders[number]) {
    const { db, heartbeat } = ctx;
    const { companyId, issue, agent, source, actorId } = await ctx.fixture();
    const issueId = issue.id, agentId = agent.id, runId = source.id;
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: actorId }; next(); });
    app.use("/api", agentRoutes(db));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const api = request(app), path = `/api/issues/${issueId}`;
    await db.update(issues).set({ status: "in_progress", responsibleUserId: actorId }).where(eq(issues.id, issueId));
    const startedAt = new Date(Date.now() - 60_000);
    await db.update(heartbeatRuns).set({ status: "running", createdAt: startedAt, startedAt, finishedAt: null,
      runtimeMode: "native", scopeKind: "issue", nativeIssueId: issueId, resultJson: null, errorCode: null }).where(eq(heartbeatRuns.id, runId));
    const card = order === "dependency" ? null : await issueThreadInteractionService(db).create({ id: issueId, companyId }, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: runId, addresseeUserId: actorId,
      payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?", selectionMode: "single", required: true,
        options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
    }, { agentId, runId });
    const [blocker] = await db.insert(issues).values({ companyId, title: "Source data", status: "todo" }).returning();
    await api.patch(path).send({ status: "blocked", blockedByIssueIds: [blocker.id] }).expect(200);
    if (!card) {
      await db.update(heartbeatRuns).set({ status: "queued", runtimeMode: "legacy", nativeIssueId: null }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blocker.id));
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
        allowRunCoalescing: false, requestedByActorType: "system", payload: { issueId, resolvedBlockerIssueId: blocker.id },
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blocker.id }),
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: blocker.id } });
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    }
    const cause = "native_continuation_requires_reconciliation";
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: issueId,
      nativePhase: "terminal_failure", errorCode: "native_session_interrupted",
      finishedAt: sql`clock_timestamp()` }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", failureCode: cause });
    const open = () => issueRecoveryActionService(db).upsertSourceScoped({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", cause, ownerType: "board", returnOwnerAgentId: agentId, fingerprint: randomUUID(),
      nextAction: "Review the stopped run.", evidence: { runId } });
    const hold = await open();
    const receipts = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
      .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
    const comment = async () => {
      await api.post(`${path}/comments`).send({ body: "Use the December data." }).expect(201);
      await waitForReal(async () => expect((await receipts()).some(w => w.payload?.commentId)).toBe(true), { timeout: 5000 });
    };
    if (card) {
      if (order === "comment first") await comment();
      await api.post(`${path}/interactions/${card.id}/respond`).send({ answers: [{ questionId: "scope", optionIds: ["current"] }] }).expect(200);
      if (order === "answer first") await comment();
    }
    const saved = await receipts();
    expect(saved.map(row => row.status)).toEqual(card ? ["deferred_issue_execution", "deferred_issue_execution"] : ["deferred_issue_execution"]);
    if (card) expect(saved[order === "answer first" ? 0 : 1].payload?.interactionId).toBe(card.id);
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      ne(heartbeatRuns.id, runId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const pass = () => heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: e => { throw e; } });
    const restore = (review = false) => issueRecoveryActionService(db).resolveActiveForIssue({ companyId, sourceIssueId: issueId,
      actionId: hold.id, status: "resolved", outcome: "restored" }).then(async () => {
        if (review) await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
      });
    const stop = async (id: string) => {
      const result = await api.post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);
      expect(result.body.status).toBe("cancelled");
    };
    const resolveBlocked = async (actionId: string) => {
      const result = await api.post(`${path}/recovery-actions/resolve`).send({ actionId, outcome: "blocked", sourceIssueStatus: "blocked",
        resolutionNote: "Wait for board sign-off." }).expect(200);
      expect(result.body.recoveryAction.outcome).toBe("blocked");
    };
    return { api, path, agentId, actorId, issueId, companyId, card, saved, hold, open, pass, receipts, runs, restore, stop, resolveBlocked, blocker };
  }

  it.each(orders.slice(0, 2))("Stop on the first queued input keeps the second saved: %s", async order => {
    const f = await fixture(order);
    await f.restore(true);
    await f.pass();
    const [first] = await f.runs();
    expect(first.status).toBe("queued");
    expect((await f.receipts()).find(r => r.id === f.saved[0].id)?.runId).toBe(first.id);
    await f.stop(first.id);
    await f.pass();
    await f.pass();
    expect(await f.runs()).toHaveLength(1);
    expect((await f.receipts()).find(r => r.id === f.saved[1].id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  const cases = orders.flatMap(order => stages.flatMap(stage => changes.map(change => ({ order, stage, change }))));
  it.each(cases)("$order: $change $stage", async ({ order, stage, change }) => {
    const f = await fixture(order);
    const { db } = ctx;
    let changed = false;
    const intervene = async () => {
      if (changed) return;
      if (change === "Stop") {
        const [other] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
          status: "queued", contextSnapshot: { issueId: f.issueId } }).returning();
        await f.stop(other.id);
      } else if (change === "board block") {
        await f.api.patch(f.path).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
      } else {
        // Checkout already moved a dependency task to in_progress. The resolve
        // route needs an open edge to move it back to blocked in that order.
        if (!f.card && stage === "before dispatch") await db.update(issues).set({ status: "todo", completedAt: null })
          .where(eq(issues.id, f.blocker.id));
        await f.resolveBlocked(stage === "before promotion" ? f.hold.id : (await f.open()).id);
      }
      changed = true;
    };
    if (stage !== "before promotion" || change !== "blocked resolution") await f.restore();
    if (stage === "before promotion") await intervene();
    await f.pass();
    if (stage !== "before promotion") {
      expect(await f.runs()).toMatchObject([{ status: "queued" }]);
      if (stage === "queued") await intervene();
      const worker = heartbeatService(db, {
        beforeRunAttempt: async () => { if (stage === "before checkout") await intervene(); },
        beforeResolvedInteractionContinuationDispatchCheck: async () => { if (stage === "before dispatch") await intervene(); },
      });
      resetProcessRunAdmissionForTests();
      try {
        await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
        await worker.drainActiveRunExecutions();
      } finally { closeProcessRunAdmission(); }
    }
    expect.soft(changed).toBe(true);
    await f.pass();
    const rows = await f.receipts();
    expect((await f.runs()).filter(run => run.status !== "cancelled").map(r => [r.contextSnapshot?.wakeReason, r.status])).toEqual([]);
    for (const [index, original] of f.saved.entries()) {
      const row = rows.find(row => row.id === original.id);
      expect(row).toMatchObject({ status: "deferred_issue_execution", runId: null, idempotencyKey: original.idempotencyKey });
      // A person's request whose run was stopped by the block says so: that is what its writer reads. Nothing else of it changes.
      if (index === 0 && order !== "dependency" && change === "board block" && stage !== "before promotion")
        expect(row!.payload).toEqual({ ...original.payload, ...HELD_BY_PERSON, executionWait: { ...original.payload!.executionWait as object, ...PERSON_BLOCK_WAIT } });
      else expect(row!.payload).toMatchObject(original.payload!);
    }
    if (change === "board block") expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0])
      .toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
  });

  it("returns the original comment if the board intervenes between staleness and claim", async () => {
    const f = await fixture("comment first");
    await f.restore();
    await f.pass();
    let changed = false;
    const worker = heartbeatService(ctx.db, { beforeChatControlRecoveryCheck: async input => {
      if (input.stage !== "claim" || changed) return;
      await f.api.patch(f.path).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
      changed = true;
    } });
    resetProcessRunAdmissionForTests();
    try { await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId); await worker.drainActiveRunExecutions(); }
    finally { closeProcessRunAdmission(); }
    expect(changed).toBe(true);
    expect((await f.receipts()).find(w => w.id === f.saved[0].id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((await f.runs()).map(r => r.status)).toEqual(["cancelled"]);
  });

  it.each(["Stop", "board block", "legacy reblock", "new prerequisite", "board release", "legacy release"])("does not regenerate the dependency after %s", async change => {
    const f = await fixture("dependency");
    const { heartbeat, db } = ctx;
    const released = change === "board release" || change === "legacy release";
    if (change.startsWith("legacy")) await db.update(agentWakeupRequests)
      .set({ payload: sql`${agentWakeupRequests.payload} - 'dependencyWait'` }).where(eq(agentWakeupRequests.id, f.saved[0].id));
    if (released) await f.resolveBlocked(f.hold.id);
    else await f.restore();
    await f.pass();
    if (released) {
      expect(await f.runs()).toEqual([]);
      await f.api.patch(f.path).send({ status: "todo" }).expect(200);
      await waitForReal(async () => expect(await f.runs()).toHaveLength(1), { timeout: 5000 });
    } else {
      const [first] = await f.runs();
      expect(first.status).toBe("queued");
      if (change === "Stop") await f.stop(first.id);
      if (change === "board block" || change === "legacy reblock") await f.api.patch(f.path).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
    }
    let added: string | undefined;
    const worker = heartbeatService(db, { beforeResolvedInteractionContinuationDispatchCheck: async () => {
      if (change !== "new prerequisite" || added) return;
      const [next] = await db.insert(issues).values({ companyId: f.companyId, title: "April figures", status: "todo" }).returning();
      await f.api.patch(f.path).send({ blockedByIssueIds: [f.blocker.id, next.id] }).expect(200);
      added = next.id;
    } });
    resetProcessRunAdmissionForTests();
    try {
      for (let i = 0; i < 2; i++) {
        await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
        await worker.drainActiveRunExecutions();
        await heartbeat.reconcileResolvedDependencyWakes({ companyId: f.companyId, issueId: f.issueId });
        await f.pass();
      }
      await heartbeat.drainActiveRunExecutions();
    } finally { closeProcessRunAdmission(); }
    if (change === "new prerequisite") expect(added).toBeDefined();
    const runs = await f.runs();
    // The local process does not submit a disposition. Its separate repair
    // attempts are not dependency delivery (see last-blocker-removal).
    expect(runs.filter(r => r.contextSnapshot?.wakeReason !== "issue_disposition_repair")
      .map(r => [r.contextSnapshot?.wakeReason, r.status])).toEqual(released
      ? [["issue_status_changed", "succeeded"]] : [["issue_blockers_resolved", "cancelled"]]);
    if (released) expect((await f.receipts()).find(w => w.id === f.saved[0].id)?.status).toBe("cancelled");
    if (added) {
      expect((await f.receipts()).find(w => w.id === f.saved[0].id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, added));
      await Promise.all([f.pass(), f.pass()]);
      await f.pass();
      expect((await f.runs()).filter(r => r.status === "queued").map(r => r.wakeupRequestId)).toEqual([f.saved[0].id]);
    }
  });

  async function retryAfterStop(holdOnStoppedRun = false) {
    const f = await fixture("comment first");
    await f.restore(true);
    await f.pass();
    const [first] = await f.runs();
    await f.stop(first.id);
    await f.pass();
    expect(await f.runs()).toHaveLength(1);
    if (holdOnStoppedRun) {
      // The stopped run's cleanup adopted the outstanding answer.
      const actions = issueRecoveryActionService(ctx.db);
      const hold = await actions.upsertSourceScoped({ companyId: f.companyId, sourceIssueId: f.issueId,
        kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", ownerType: "board",
        returnOwnerAgentId: f.agentId, fingerprint: randomUUID(), nextAction: "Review the stopped run.", evidence: { runId: first.id } });
      await ctx.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload},
        '{executionWait,recoveryActionId}', to_jsonb(${hold.id}::text))` }).where(eq(agentWakeupRequests.id, f.saved[1].id));
      await actions.resolveActiveForIssue({ companyId: f.companyId, sourceIssueId: f.issueId,
        actionId: hold.id, status: "resolved", outcome: "restored" });
    }
    await ctx.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.blocker.id));
    const idempotencyKey = randomUUID();
    const retry = () => f.api.post(`${f.path}/retry`).send({ observedRunId: first.id, idempotencyKey }).expect(202);
    const click = await retry();
    expect(click.body.accepted).toBe(true);
    expect((await retry()).body.requestId).toBe(click.body.requestId);
    return f;
  }

  it.each(["continue", "source Stop", "later Stop", "board block", "detached Retry"])("returns the saved answer with its Retry after a review change: %s", async change => {
    const f = await retryAfterStop(change === "source Stop");
    // Only the requested Retry gets a slot. Its completion queues the answer.
    const worker = heartbeatService(ctx.db, { beforeRunAttempt: async () => closeProcessRunAdmission() });
    resetProcessRunAdmissionForTests();
    try {
      await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await worker.drainActiveRunExecutions();
    } finally { closeProcessRunAdmission(); }
    const answer = f.saved[1];
    const attempts = async () => (await f.runs()).filter(r => r.wakeupRequestId === answer.id);
    const queued = await attempts();
    expect(queued).toMatchObject([{ status: "queued", contextSnapshot: { savedPersonDecision: {
      status: "in_review", explicitRetryAt: expect.any(String) } } }]);
    await f.api.patch(f.path).send({ status: "in_progress" }).expect(200);
    // Stop at the transaction boundary, before the worker can drain the returned answer.
    expect(await createPostgresRunDispatchAdapter(ctx.db).cancelStaleQueuedRun({ companyId: f.companyId,
      runId: queued[0].id, expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled" });
    expect(await attempts()).toMatchObject([{ status: "cancelled", resultJson: { savedReceiptReturned: true } }]);
    const receipt = async () => (await f.receipts()).find(w => w.id === answer.id);
    expect.soft(await receipt()).toMatchObject({ reason: answer.reason, status: "deferred_issue_execution", runId: null });
    if (change === "later Stop") {
      const [other] = await ctx.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
        status: "queued", contextSnapshot: { issueId: f.issueId } }).returning();
      await f.stop(other.id);
    } else if (change === "board block") {
      await f.api.patch(f.path).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
    } else if (change === "detached Retry") {
      const retry = (await f.receipts()).find(w => w.reason === "task_retry" && w.status === "coalesced")!;
      await ctx.db.update(agentWakeupRequests).set({ runId: null }).where(eq(agentWakeupRequests.id, retry.id));
    }
    await Promise.all([f.pass(), f.pass()]);
    await f.pass();
    if (change !== "continue" && change !== "source Stop") {
      expect(await attempts()).toHaveLength(1);
      expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      return;
    }
    expect((await attempts()).map(r => r.status)).toEqual(["cancelled", "queued"]);
    resetProcessRunAdmissionForTests();
    try {
      await ctx.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await ctx.heartbeat.drainActiveRunExecutions();
      await f.pass();
    } finally { closeProcessRunAdmission(); }
    const delivered = await attempts();
    expect(delivered.map(r => r.status)).toEqual(["cancelled", "succeeded"]);
    expect(await materializeNativeInteractionResponses({ db: ctx.db, companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId: delivered[1].id, interactionIds: [f.card!.id] })).toMatchObject([{ response: {
        status: "answered", result: { answers: [{ questionId: "scope", optionIds: ["current"] }] } } }]);
  });

  it("an explicit Retry after Stop releases the exact saved answer once", async () => {
    const f = await retryAfterStop();
    resetProcessRunAdmissionForTests();
    try {
      for (let i = 0; i < 3; i++) {
        await ctx.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
        await ctx.heartbeat.drainActiveRunExecutions();
        await f.pass();
      }
    } finally { closeProcessRunAdmission(); }
    const answers = (await f.runs()).filter(r => r.contextSnapshot?.interactionId === f.card!.id);
    expect(answers.map(r => r.status)).toEqual(["succeeded"]);
    expect(answers[0].wakeupRequestId).toBe(f.saved[1].id);
    expect(await materializeNativeInteractionResponses({ db: ctx.db, companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId: answers[0].id, interactionIds: [f.card!.id] })).toMatchObject([{ response: {
        status: "answered", result: { answers: [{ questionId: "scope", optionIds: ["current"] }] } } }]);
  });
});
