import { randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { selectPaperclipPromptSections } from "@paperclipai/adapter-utils/server-utils";
import { agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueQuestionResponseDeliveries, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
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
import { savedAnswerWait } from "../services/question-response-delivery.js";
import { setupDeferredReceiptSuite, waitForReal } from "./helpers/deferred-execution-receipt-harness.js";

const orders = ["answer first", "comment first", "dependency"] as const;
const stages = ["before promotion", "queued", "before checkout", "before dispatch"] as const;
const changes = ["Stop", "board block", "blocked resolution"] as const;
const ANSWER = "Juniper ledger";
const MODEL = "receipt_model";
const descriptor = { owner: "board", action: "Wait for sign-off" };

describe("authority for a saved recovery request", () => {
  const ctx = setupDeferredReceiptSuite();
  // Stands for an agent program outside the Runner: it keeps what its model reads, and reports its token use.
  const told: Array<{ runId: string; prompt: string }> = [];
  beforeAll(() => {
    closeProcessRunAdmission();
    registerServerAdapter({ type: MODEL, supportsLocalAgentJwt: false, execute: async ({ runId, context, onMeta }) => {
      const { wakePrompt, taskContextNote } = selectPaperclipPromptSections(context, { resumedSession: false });
      const prompt = `${wakePrompt}\n\n${taskContextNote}`;
      told.push({ runId, prompt });
      await onMeta?.({ adapterType: MODEL, command: MODEL, prompt });
      return { exitCode: 0, signal: null, timedOut: false, provider: "test", model: "test", usageBasis: "per_run",
        usage: { inputTokens: 20, outputTokens: 2 } };
    }, testEnvironment: async () => ({ adapterType: MODEL, status: "pass", checks: [], testedAt: new Date().toISOString() }) });
  });
  beforeEach(() => { told.length = 0; });
  afterAll(() => { resetProcessRunAdmissionForTests(); unregisterServerAdapter(MODEL); });

  async function fixture(order: typeof orders[number]) {
    const { db, heartbeat } = ctx;
    const { companyId, issue, agent, source, actorId } = await ctx.fixture();
    const issueId = issue.id, agentId = agent.id, runId = source.id;
    const app = express();
    let speaker = actorId;
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: speaker }; next(); });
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
        options: [{ id: "current", label: ANSWER }, { id: "all", label: "All" }] }] },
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
    const delivery = async () => (await db.select().from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.interactionId, card!.id)))[0];
    /** Runs whose model read the answer's own words. */
    const readBy = () => told.filter(turn => turn.prompt.includes(ANSWER)).map(turn => turn.runId);
    const work = async () => {
      await db.update(agents).set({ adapterType: MODEL }).where(eq(agents.id, agentId));
      resetProcessRunAdmissionForTests();
      try {
        for (let i = 0; i < 3; i++) {
          await pass();
          await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
          await heartbeat.drainActiveRunExecutions();
        }
      } finally { closeProcessRunAdmission(); }
    };
    /** Sends a message, lets the agent work, and returns the run that read the message. */
    const say = async (body: string, by = actorId, to = path) => {
      speaker = by;
      try { await api.post(`${to}/comments`).send({ body }).expect(201); } finally { speaker = actorId; }
      const before = told.length;
      await work();
      const turn = told.slice(before).find(item => item.prompt.includes(body));
      expect(turn, `no turn read "${body}"`).toBeDefined();
      return turn!.runId;
    };
    const speakAs = (id: string) => { speaker = id; };
    return { api, path, speakAs, agentId, actorId, issueId, companyId, card, saved, hold, open, pass, receipts, runs, restore, stop, resolveBlocked, blocker,
      delivery, readBy, work, say };
  }

  /** A Stop holds the answer. It waits, unread, until its own author goes on with this task, and then it is read once. */
  async function heldUntilItsAuthorGoesOn(f: Awaited<ReturnType<typeof fixture>>) {
    const answer = f.saved.find(row => row.payload?.interactionId)!;
    const waits = async () => {
      expect(f.readBy()).toEqual([]);
      // A run that a person's block cancelled before it started keeps its mark on the answer. Its author's next message takes it back.
      const kept = await f.delivery();
      if (kept.status === "reserved") expect((await f.runs()).find(run => run.id === kept.targetRunId)).toMatchObject({ status: "cancelled", errorCode: "issue_blocked" });
      else expect(kept.status).toBe("held");
      expect((await f.receipts()).find(row => row.id === answer.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        idempotencyKey: answer.idempotencyKey, payload: { ...answer.payload, executionWait: savedAnswerWait } });
      expect((await f.runs()).filter(run => run.wakeupRequestId === answer.id && run.status !== "cancelled")).toEqual([]);
    };
    await waits();
    const other = randomUUID(), at = new Date();
    await ctx.db.insert(authUsers).values({ id: other, name: "Second operator", email: `${other}@example.test`, createdAt: at, updatedAt: at });
    await ctx.db.insert(companyMemberships).values({ companyId: f.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
    await f.say("A colleague asks for the totals.", other);
    await waits();
    const [neighbour] = await ctx.db.insert(issues).values({ companyId: f.companyId, title: "Another task", status: "todo",
      assigneeAgentId: f.agentId, responsibleUserId: f.actorId }).returning();
    await f.say("Start with the other task.", f.actorId, `/api/issues/${neighbour.id}`);
    await waits();
    const next = await f.say("Please go on.");
    expect(f.readBy()).toEqual([next]);
    expect((await f.runs()).find(run => run.id === next)).toMatchObject({ agentId: f.agentId, contextSnapshot: { issueId: f.issueId } });
    await readOnce(f, next);
  }

  /** The run read the answer, and nothing brings it a second time. */
  async function readOnce(f: Awaited<ReturnType<typeof fixture>>, runId: string) {
    const answer = f.saved.find(row => row.payload?.interactionId)!;
    expect(await f.delivery()).toMatchObject({ status: "delivered", targetRunId: runId });
    expect((await f.receipts()).find(row => row.id === answer.id)).toMatchObject({ status: "coalesced", runId });
    expect((await f.runs()).filter(run => run.wakeupRequestId === answer.id && run.status !== "cancelled")).toEqual([]);
    expect(await materializeNativeInteractionResponses({ db: ctx.db, companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId, interactionIds: [f.card!.id] })).toMatchObject([{ response: {
        status: "answered", result: { answers: [{ questionId: "scope", optionIds: ["current"] }] } } }]);
    await f.say("One more thing.");
    await f.work();
    expect(f.readBy()).toEqual([runId]);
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
    // The Stop holds an answer that had no run of its own yet. An answer whose own run was waiting keeps its wait.
    const held = change === "Stop" && (stage === "before promotion" || order === "comment first");
    for (const [index, original] of f.saved.entries()) {
      const row = rows.find(row => row.id === original.id);
      expect(row).toMatchObject({ status: "deferred_issue_execution", runId: null, idempotencyKey: original.idempotencyKey });
      // A person's request whose run was stopped by the block says so: that is what its writer reads. Nothing else of it changes.
      if (index === 0 && order !== "dependency" && change === "board block" && stage !== "before promotion")
        expect(row!.payload).toEqual({ ...original.payload, ...HELD_BY_PERSON, executionWait: { ...original.payload!.executionWait as object, ...PERSON_BLOCK_WAIT } });
      else expect(row!.payload).toMatchObject(held && original.payload?.interactionId ? { ...original.payload, executionWait: savedAnswerWait } : original.payload!);
    }
    if (held && f.card) await heldUntilItsAuthorGoesOn(f);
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

  async function retryAfterStop(holdOnStoppedRun = false, prepare?: (f: Awaited<ReturnType<typeof fixture>>) => Promise<unknown>) {
    const f = await fixture("comment first");
    await prepare?.(f);
    await f.restore(true);
    await f.pass();
    const [first] = await f.runs();
    await f.stop(first.id);
    await f.pass();
    expect(await f.runs()).toHaveLength(1);
    expect(await f.delivery()).toMatchObject({ status: "held", targetRunId: null });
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
    // The click took the answer into the Retry's own run, which has not started.
    const answer = f.saved[1];
    const [retried] = (await f.runs()).filter(run => run.contextSnapshot?.wakeReason === "task_retry");
    expect(retried).toMatchObject({ status: "queued" });
    expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: retried.id });
    await f.api.patch(f.path).send({ status: "in_progress" }).expect(200);
    // The review change does not take the answer from its Retry.
    expect(await createPostgresRunDispatchAdapter(ctx.db).cancelStaleQueuedRun({ companyId: f.companyId,
      runId: retried.id, expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "not_stale" });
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
    expect(f.readBy()).toEqual([]);
    await f.work();
    if (change !== "continue" && change !== "source Stop") {
      // The click no longer covers the answer: it stays saved until the person goes on again.
      expect(f.readBy()).toEqual([]);
      expect((await f.receipts()).find(w => w.id === answer.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await heldUntilItsAuthorGoesOn(f);
      return;
    }
    expect(f.readBy()).toEqual([retried.id]);
    await readOnce(f, retried.id);
  });

  it.each([false, true])("two people's saved answers in one run each follow their own Retry (blocked between the clicks: %s)", async blocked => {
    const colleague = randomUUID(), at = new Date(), COLLEAGUE_ANSWER = "Walnut ledger";
    const { db } = ctx;
    const f = await retryAfterStop(false, async f => {
      await db.insert(authUsers).values({ id: colleague, name: "Second operator", email: `${colleague}@example.test`, createdAt: at, updatedAt: at });
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalId: colleague, principalType: "user", status: "active", membershipRole: "owner" });
      const agent = { agentId: f.agentId, runId: String(f.hold.evidence.runId) };
      const card = await issueThreadInteractionService(db).create({ id: f.issueId, companyId: f.companyId }, {
        kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: agent.runId, addresseeUserId: colleague,
        payload: { version: 1, questions: [{ id: "second", prompt: "Which other report?", selectionMode: "single", required: true,
          options: [{ id: "walnut", label: COLLEAGUE_ANSWER }, { id: "none", label: "None" }] }] },
      }, agent);
      f.speakAs(colleague);
      await f.api.post(`${f.path}/interactions/${card.id}/respond`).send({ answers: [{ questionId: "second", optionIds: ["walnut"] }] }).expect(200);
      f.speakAs(f.actorId);
    });
    const deliveries = async () => Object.fromEntries((await db.select().from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.issueId, f.issueId))).map(row => [row.answeringUserId === colleague ? "colleague" : "author", row.status]));
    const [first, waiting] = await f.runs();
    // The waiting run is an automatic retry, as after a failure before the program started. A second click joins it.
    await db.update(heartbeatRuns).set({ retryOfRunId: first.id }).where(eq(heartbeatRuns.id, waiting.id));
    if (blocked) await f.api.patch(f.path).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
    f.speakAs(colleague);
    await f.api.post(`${f.path}/retry`).send({ observedRunId: waiting.id, idempotencyKey: randomUUID() }).expect(202);
    f.speakAs(f.actorId);
    expect(await deliveries()).toEqual({ author: "reserved", colleague: "reserved" });
    await f.work();
    const readByColleagueAnswer = () => told.filter(turn => turn.prompt.includes(COLLEAGUE_ANSWER)).map(turn => turn.runId);
    expect(readByColleagueAnswer()).toEqual([waiting.id]);
    // The block is newer than the author's click, not than the colleague's.
    expect(f.readBy()).toEqual(blocked ? [] : [waiting.id]);
    expect(await deliveries()).toEqual({ author: blocked ? "held" : "delivered", colleague: "delivered" });
    const next = await f.say("Please go on.");
    expect(f.readBy()).toEqual([blocked ? next : waiting.id]);
    expect(readByColleagueAnswer()).toEqual([waiting.id]);
  });

  it("an explicit Retry after Stop releases the exact saved answer once", async () => {
    const f = await retryAfterStop();
    const [retried] = (await f.runs()).filter(run => run.contextSnapshot?.wakeReason === "task_retry");
    await f.work();
    await f.work();
    expect(f.readBy()).toEqual([retried.id]);
    expect((await f.runs()).find(run => run.id === retried.id)?.status).toBe("succeeded");
    await readOnce(f, retried.id);
  });
});
