import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  issueTreeHoldMembers, issueTreeHolds, workspaceOperations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { executionControlSchedule, registerExecutionControlWork } from "../services/execution-control-work.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { deliverPendingPauseResumes, HOLD_CARRY_HORIZON_MS, resumePauseInterruptedWork } from "../services/issue-tree-resume.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's message cancelled by a subtree pause, driven through the real hold routes (pause, cancel and
// release over HTTP, with their own run Stops and wake cancellation) on a real database with the production
// tree control, resume pass, sweep and heartbeat wake admission. Nothing is mocked. Process run admission is
// closed, so an admitted wake stays a queued run that is read from its row.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a person's message across a subtree pause, through the hold routes", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("subtree-pause-carry-routes-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => { resetProcessRunAdmissionForTests(); await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const wakeup = (agentId: string, opts: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1]) => heartbeat.wakeup(agentId, opts);
  const system = { actorType: "system" as const, actorId: "system" };

  function app(companyId: string) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: "board-user", companyIds: [companyId],
        source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    server.use("/api", issueTreeControlRoutes(db));
    server.use(errorHandler);
    return server;
  }

  type Fixture = { companyId: string; agentId: string; rootId: string; taskId: string };

  async function seedTask(): Promise<Fixture> {
    const companyId = randomUUID(), agentId = randomUUID(), rootId = randomUUID(), taskId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: rootId, companyId, title: "Root", status: "todo", priority: "medium" });
    // The person responsible for the task: a run with no message of its own (a bare restart, an operator's
    // wake) is attributed to them.
    await db.insert(issues).values({ id: taskId, companyId, parentId: rootId, title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: "board-user" });
    return { companyId, agentId, rootId, taskId };
  }

  /** A person's comment and its verified waiting wake for `agentId` (saved, no run). */
  async function personMessage(f: Fixture, options: { author?: string; ageMs?: number; agentId?: string } = {}) {
    const commentId = randomUUID(), requestedAt = new Date(Date.now() - (options.ageMs ?? 60_000));
    const author = options.author ?? "board-user";
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: author, body: `A message from ${author}.`, createdAt: requestedAt, updatedAt: requestedAt });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: options.agentId ?? f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: author, requestedAt, idempotencyKey: `issue-comment:${commentId}`,
      payload: { issueId: f.taskId, commentId, _paperclipWakeContext: { issueId: f.taskId, taskId: f.taskId, source: "issue.comment",
        wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    return commentId;
  }

  async function pause(f: Fixture, rootId = f.rootId) {
    const res = await request(app(f.companyId)).post(`/api/issues/${rootId}/tree-holds`).send({ mode: "pause", reason: "operator pause" });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
    return res.body.hold.id as string;
  }

  async function release(f: Fixture, holdId: string, options: { wakeAgents?: boolean; wakeFailures?: boolean } = {}) {
    const res = await request(app(f.companyId)).post(`/api/issues/${f.rootId}/tree-holds/${holdId}/release`)
      .send({ reason: "operator resumed", ...(options.wakeAgents ? { metadata: { wakeAgents: true } } : {}) });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
    if (!options.wakeFailures) expect(res.body.wakeFailures).toBeUndefined();
    return res.body;
  }

  /** A worker pass 30 s later: every saved receipt of the company is due again. */
  async function workerPass(companyId: string) {
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
  }

  async function settle(f: Fixture, passes = 2) {
    for (let pass = 1; pass <= passes; pass += 1) {
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + pass * 120_000));
      await workerPass(f.companyId);
    }
  }

  /** Runs that carry the comment (cancelled ones excluded), and live wakes that carry it with no run. */
  async function carried(companyId: string, commentId: string) {
    const runs = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`coalesce(${heartbeatRuns.contextSnapshot}->'wakeCommentIds', '[]'::jsonb) ? ${commentId}`)))
      .filter(run => run.status !== "cancelled");
    const wakes = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));
    const waiting = wakes.filter(wake => !wake.runId && !["cancelled", "skipped", "failed", "completed"].includes(wake.status));
    const trace = JSON.stringify(wakes.map(wake => [wake.status, wake.reason, wake.requestedByActorType, wake.runId,
      (wake.payload as { executionWait?: { reason?: string } } | null)?.executionWait?.reason ?? null]));
    return { runs, wakes, waiting, trace };
  }

  async function expectOneRun(companyId: string, commentId: string) {
    const { runs, waiting, trace } = await carried(companyId, commentId);
    expect(runs, trace).toHaveLength(1);
    expect(waiting, trace).toEqual([]);
    return runs[0]!;
  }

  /** The abandonments published on the task (issue.tree_hold_carry_abandoned). */
  async function abandonments(f: Fixture) {
    return (await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.entityId, f.taskId),
      eq(activityLog.action, "issue.tree_hold_carry_abandoned"))))
      .map(row => ({ reason: (row.details as { reason?: string }).reason, commentIds: (row.details as { commentIds?: string[] }).commentIds }));
  }

  async function member(f: Fixture, holdId: string) {
    const [row] = await db.select().from(issueTreeHoldMembers)
      .where(and(eq(issueTreeHoldMembers.holdId, holdId), eq(issueTreeHoldMembers.issueId, f.taskId)));
    return row;
  }

  /** The task's live run, which the pause route stops (a legacy process run: its Stop leaves a reconciliation). */
  async function liveRun(f: Fixture) {
    const earlierId = randomUUID();
    await db.insert(issueComments).values({ id: earlierId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "board-user", body: "First request.", createdAt: new Date(Date.now() - 120_000) });
    const [live] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
      invocationSource: "on_demand", startedAt: new Date(Date.now() - 90_000), createdAt: new Date(Date.now() - 90_000),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, wakeCommentIds: [earlierId] } }).returning();
    await db.update(issues).set({ executionRunId: live!.id }).where(eq(issues.id, f.taskId));
    return live!;
  }

  /** The stopped legacy run's reconciliation settles; the executor's settlement then resumes the task (heartbeat.ts). */
  async function settleStoppedRun(f: Fixture, wake = wakeup) {
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.taskId), eq(issueRecoveryActions.status, "active")));
    expect(await getExecutionBlocker(db, f.companyId, f.taskId)).toBeNull();
    return resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.taskId], actor: system, wakeup: wake });
  }

  /** A blocker with no relation to the carried messages: an older run of the task awaits verification. */
  async function addBlocker(f: Fixture) {
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "failed", finishedAt: new Date(Date.now() - 200_000), createdAt: new Date(Date.now() - 300_000),
      contextSnapshot: { issueId: f.taskId } }).returning();
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: source!.id, evidence: { runId: source!.id },
      nextAction: "Verify execution outcome" }).returning();
    return action!.id;
  }

  // First in the file: the worker's schedule reads pending work across the whole database.
  it("retries a carry the release left pending through the real continuation worker, with no direct sweep", async () => {
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined });
    try {
      // The production continuation duty and schedule (index.ts), on an idle worker.
      await registerExecutionControlWork(coordinator, [{ queue: DELIVERY_QUEUES.executionContinuation,
        run: () => deliverPendingPauseResumes(db, wakeup), next: executionControlSchedule(db).continuation }]).ready;
      await new Promise(resolve => setTimeout(resolve, 500));
      const f = await seedTask();
      const commentId = await personMessage(f);
      const holdId = await pause(f);
      // The agent is paused, so the release cannot send the message: the wake is refused and the carry stays pending.
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
      await release(f, holdId, { wakeFailures: true });
      expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ commentIds: [commentId] });
      expect((await member(f, holdId))!.returnedCommentIds).not.toHaveProperty("settled");
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      // Only the worker retries it now.
      const deadline = Date.now() + 40_000;
      while (Date.now() < deadline && !(await carried(f.companyId, commentId)).runs.length) {
        await new Promise(resolve => setTimeout(resolve, 500));
      }
      await expectOneRun(f.companyId, commentId);
      expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "delivered" });
    } finally {
      await coordinator.stop();
    }
  }, 60_000);

  it("never carries a deleted or Stop-returned message into the stopped run's restart, and keeps dispatch order", async () => {
    const f = await seedTask();
    const live = await liveRun(f);
    // Saved out of order: the later messages first.
    const stopped = await personMessage(f, { author: "bob", ageMs: 20_000 });
    const deleted = await personMessage(f, { author: "mallory", ageMs: 30_000 });
    const second = await personMessage(f, { author: "dora", ageMs: 50_000 });
    const first = await personMessage(f, { author: "alice", ageMs: 60_000 });
    const holdId = await pause(f);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, live.id)))[0]!.status).toBe("cancelled");
    // During the pause the person deletes one message (the tombstone keeps its author) and a person's Stop of
    // the stopped run hands another back to the input box (person-stop-before-turn.ts records it on that run).
    await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, deleted));
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      ${JSON.stringify({ personStop: { requestedAt: new Date().toISOString(), returned: [stopped] } })}::jsonb` })
      .where(eq(heartbeatRuns.id, live.id));
    await release(f, holdId);
    await settleStoppedRun(f);
    const [restart] = await db.select().from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${live.id}`)));
    expect(restart, "the stopped run is restarted").toBeTruthy();
    // Only the live messages, in the order they were sent: the run's identity is the last one's author (dora).
    expect(queuedCommentIdsFromWakePayload(restart!.payload)).toEqual([first, second]);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, restart!.runId!));
    expect(run!.contextSnapshot?.wakeCommentIds).toEqual([first, second]);
    for (const id of [deleted, stopped]) expect((await carried(f.companyId, id)).runs).toEqual([]);
  }, 60_000);

  it("carries a standalone message set in dispatch order", async () => {
    const f = await seedTask();
    const later = await personMessage(f, { author: "dora", ageMs: 30_000 });
    const earlier = await personMessage(f, { author: "alice", ageMs: 60_000 });
    await release(f, await pause(f));
    const run = await expectOneRun(f.companyId, earlier);
    expect(run.contextSnapshot?.wakeCommentIds).toEqual([earlier, later]);
  }, 60_000);

  it("keeps the stopped run's restart owed when a blocker appears at its admission, then sends it once", async () => {
    const f = await seedTask();
    const live = await liveRun(f);
    const commentId = await personMessage(f);
    const holdId = await pause(f);
    await release(f, holdId);
    let actionId = "";
    // The settlement's blocker check passes; a blocker lands before the restart reaches admission.
    await settleStoppedRun(f, async (agentId, opts) => { actionId = await addBlocker(f); return wakeup(agentId, opts); });
    expect(actionId).not.toBe("");
    const held = await carried(f.companyId, commentId);
    // No system restart is left stranded behind the blocker's wait (only a person's saved message is released
    // from one), and the restart stays owed.
    expect(held.waiting, held.trace).toEqual([]);
    expect(held.runs).toEqual([]);
    const [stoppedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, live.id));
    expect((stoppedRun!.resultJson?.treeHoldResume as { state?: string }).state).toBe("pending");
    // While the blocker stands, the sweep keeps it owed and sends nothing.
    await settle(f);
    expect((await carried(f.companyId, commentId)).runs).toEqual([]);
    await db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, actionId));
    await settle(f);
    const run = await expectOneRun(f.companyId, commentId);
    expect(run.contextSnapshot?.interruptedRunId).toBe(live.id);
    await settle(f);
    await expectOneRun(f.companyId, commentId);
  }, 90_000);

  it("does not resend to the new assignee a message the original assignee's first turn accepted", async () => {
    const f = await seedTask();
    const successor = randomUUID();
    await db.insert(agents).values({ id: successor, companyId: f.companyId, name: "Successor", status: "idle", adapterType: "process" });
    const commentId = await personMessage(f);
    // The original assignee's run took the message into its first turn and the provider accepted it; the
    // deferred wake still holds the message (first-turn-queued-input.ts).
    const claimedAt = new Date().toISOString();
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      startedAt: new Date(Date.now() - 10_000), finishedAt: new Date(Date.now() - 5_000), createdAt: new Date(Date.now() - 10_000),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1",
        runId, claimedAt, commentIds: [commentId] } } });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId, agentId: f.agentId, seq: 1, eventType: "turn.accepted" });
    const holdId = await pause(f);
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ commentIds: [commentId] });
    // The task moves to another agent during the pause.
    await db.update(issues).set({ assigneeAgentId: successor }).where(eq(issues.id, f.taskId));
    await release(f, holdId);
    await settle(f);
    const { runs, waiting, wakes, trace } = await carried(f.companyId, commentId);
    expect(runs.filter(run => run.id !== runId), trace).toEqual([]);
    expect(waiting, trace).toEqual([]);
    expect(wakes.filter(wake => wake.reason === "issue_tree_resumed"), trace).toEqual([]);
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "delivered" });
  }, 60_000);

  for (const wakeAgents of [false, true]) {
    it(`delivers once when a second pause stops the first carry's queued run (release ${wakeAgents ? "wakes affected agents" : "alone"})`, async () => {
      const f = await seedTask();
      const commentId = await personMessage(f);
      await release(f, await pause(f), { wakeAgents });
      const first = await expectOneRun(f.companyId, commentId);
      expect(first.status).toBe("queued");
      // The second pause's route stops the queued run (and so its bound wake) before it ever started.
      const second = await pause(f);
      const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.id));
      expect(stopped!.status).toBe("cancelled");
      expect((await carried(f.companyId, commentId)).runs).toEqual([]);
      await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
        .where(and(eq(issueRecoveryActions.sourceIssueId, f.taskId), eq(issueRecoveryActions.status, "active")));
      await release(f, second, { wakeAgents });
      await settle(f);
      const run = await expectOneRun(f.companyId, commentId);
      expect(run.id).not.toBe(first.id);
      // Every wake for the task after the second release carries the message: none is a bare wake.
      const later = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.createdAt} > ${stopped!.finishedAt!.toISOString()}::timestamptz`, eq(agentWakeupRequests.reason, "issue_tree_resumed"))))
        .filter(wake => wake.status !== "skipped");
      expect(later.map(wake => queuedCommentIdsFromWakePayload(wake.payload))).toEqual([[commentId]]);
    }, 90_000);
  }

  it("sends a carried message with the wake when the release wakes affected agents", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f);
    await release(f, await pause(f), { wakeAgents: true });
    const run = await expectOneRun(f.companyId, commentId);
    const tasks = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .filter(candidate => candidate.status !== "cancelled");
    // One run for the task: the carry's, not a bare wake beside it.
    expect(tasks.map(candidate => candidate.id)).toEqual([run.id]);
  }, 60_000);

  it("records nothing on an active pause when a cancel operation runs under it", async () => {
    const f = await seedTask();
    const holdId = await pause(f);
    const commentId = await personMessage(f);
    // A cancel operation on the task, inside the paused tree, cancels the person's wake.
    const res = await request(app(f.companyId)).post(`/api/issues/${f.taskId}/tree-holds`).send({ mode: "cancel", reason: "operator cancel" });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
    const [wake] = (await carried(f.companyId, commentId)).wakes;
    expect(wake!.status).toBe("cancelled");
    expect((await member(f, holdId))!.returnedCommentIds ?? null).toBeNull();
  }, 60_000);
  it("restarts the stopped run's original work when the only carried message was deleted", async () => {
    const f = await seedTask();
    const live = await liveRun(f);
    const commentId = await personMessage(f);
    const holdId = await pause(f);
    await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, commentId));
    await release(f, holdId);
    await settleStoppedRun(f);
    const [restart] = await db.select().from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${live.id}`)));
    // No deleted id rides the restart, so the queue's claim cannot discard it as queued_comment_discarded
    // (heartbeat/queue.ts): the original work restarts.
    expect(queuedCommentIdsFromWakePayload(restart!.payload)).toEqual([]);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, restart!.runId!));
    expect(run!.status).toBe("queued");
    expect(run!.contextSnapshot?.interruptedRunId).toBe(live.id);
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "abandoned", reason: "comments_deleted" });
    expect(await abandonments(f)).toEqual([{ reason: "comments_deleted", commentIds: [commentId] }]);
  }, 60_000);

  it("keeps the operator's wake when the release wakes affected agents and no carried message survives", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f);
    const holdId = await pause(f);
    await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, commentId));
    await release(f, holdId, { wakeAgents: true });
    const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)));
    expect(runs).toHaveLength(1);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runs[0]!.id));
    expect(wake).toMatchObject({ reason: "issue_tree_resumed", requestedByActorType: "user" });
    expect(queuedCommentIdsFromWakePayload(wake!.payload)).toEqual([]);
  }, 60_000);

  it("sends no carry when a resume run already answered the message from the task history", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f);
    const holdId = await pause(f);
    const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, commentId));
    // A resume run with no message ids read the comment's current revision in the task history and succeeded.
    const [resume] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      invocationSource: "assignment", startedAt: new Date(Date.now() - 5_000), finishedAt: new Date(),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, wakeReason: "issue_tree_resumed" } }).returning();
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: resume!.id, agentId: f.agentId, seq: 1,
      eventType: "task_history.read", payload: { comments: { [commentId]: comment!.updatedAt.toISOString() } } });
    await release(f, holdId);
    await settle(f);
    const { wakes, waiting, trace } = await carried(f.companyId, commentId);
    expect(wakes.filter(wake => wake.reason === "issue_tree_resumed"), trace).toEqual([]);
    expect(waiting, trace).toEqual([]);
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "delivered" });
  }, 60_000);

  it("publishes an abandonment on the task: at the release, and from a later sweep", async () => {
    const assigned = await seedTask();
    const first = await personMessage(assigned);
    const firstHold = await pause(assigned);
    await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: "board-user" }).where(eq(issues.id, assigned.taskId));
    await release(assigned, firstHold);
    expect(await abandonments(assigned)).toEqual([{ reason: "task_user_assigned", commentIds: [first] }]);

    const blocked = await seedTask();
    const second = await personMessage(blocked);
    const secondHold = await pause(blocked);
    await addBlocker(blocked);
    await release(blocked, secondHold);
    expect(await abandonments(blocked)).toEqual([]);
    await db.update(issueTreeHolds).set({ createdAt: new Date(Date.now() - HOLD_CARRY_HORIZON_MS - 60_000) })
      .where(eq(issueTreeHolds.id, secondHold));
    await settle(blocked);
    expect(await abandonments(blocked)).toEqual([{ reason: "expired", commentIds: [second] }]);
    await settle(blocked);
    expect(await abandonments(blocked)).toHaveLength(1);
  }, 60_000);

  it("never sends a carry the sweep expired, through the stopped run's restart", async () => {
    const f = await seedTask();
    const live = await liveRun(f);
    const commentId = await personMessage(f);
    const holdId = await pause(f);
    await release(f, holdId);
    // The stopped run's reconciliation is still open, so its restart has not come; the pause is past the horizon.
    await db.update(issueTreeHolds).set({ createdAt: new Date(Date.now() - HOLD_CARRY_HORIZON_MS - 60_000) })
      .where(eq(issueTreeHolds.id, holdId));
    await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "abandoned", reason: "expired" });
    await settleStoppedRun(f);
    const [restart] = await db.select().from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${live.id}`)));
    expect(restart, "the stopped run is restarted").toBeTruthy();
    expect(queuedCommentIdsFromWakePayload(restart!.payload)).toEqual([]);
    expect((await carried(f.companyId, commentId)).runs).toEqual([]);
  }, 60_000);

  it("lets no expiry win while a release is sending the carry", async () => {
    const f = await seedTask();
    const commentId = await personMessage(f);
    const holdId = await pause(f);
    // The release's send is in flight when the pause passes the horizon and a sweep runs.
    const inFlight = async (agentId: string, opts: Parameters<typeof wakeup>[1]) => {
      await db.update(issueTreeHolds).set({ createdAt: new Date(Date.now() - HOLD_CARRY_HORIZON_MS - 60_000) })
        .where(eq(issueTreeHolds.id, holdId));
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
      return wakeup(agentId, opts);
    };
    const service = issueTreeControlService(db);
    await service.releaseHold(f.companyId, f.rootId, holdId, { reason: "operator resumed",
      actor: { actorType: "user", actorId: "board-user", userId: "board-user" } });
    await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.taskId], rootIssueId: f.rootId,
      actor: { actorType: "user", actorId: "board-user" }, wakeup: inFlight });
    await expectOneRun(f.companyId, commentId);
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "delivered" });
    expect(await abandonments(f)).toEqual([]);
  }, 60_000);
  // The box's "gr4" shape: the task is reassigned from A2 to A1 while A2's turn is live (A2's run is stopped as
  // issue_reassigned and leaves a no-replay hold until its workspace is restored; A1's assignment run is queued),
  // the person comments, the operator pauses and resumes. The pause stops A1's queued run, so the release owes
  // that run's restart, and the restart cannot go while A2's hold stands. Exactly one run must still carry the
  // message once the hold clears, with no further release or settlement to trigger it.
  it("delivers once after a reassign, when the pause stopped the new assignee's queued run behind a hold", async () => {
    const companyId = randomUUID(), previous = randomUUID(), agentId = randomUUID(), rootId = randomUUID(), taskId = randomUUID();
    const nativeAgent = { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } };
    await db.insert(companies).values({ id: companyId, name: "Reassign", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values([{ id: previous, companyId, name: "A2", status: "idle", ...nativeAgent },
      { id: agentId, companyId, name: "A1", status: "idle", ...nativeAgent }]);
    await db.insert(issues).values({ id: rootId, companyId, title: "Root", status: "todo", priority: "medium" });
    await db.insert(issues).values({ id: taskId, companyId, parentId: rootId, title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: "board-user" });
    const f = { companyId, agentId, rootId, taskId };
    const stoppedAt = new Date(Date.now() - 30_000);
    const [old] = await db.insert(heartbeatRuns).values({ companyId, agentId: previous, status: "cancelled",
      runtimeMode: "native", invocationSource: "assignment", nativeIssueId: taskId, errorCode: "issue_reassigned",
      startedAt: new Date(stoppedAt.getTime() - 30_000), finishedAt: stoppedAt, createdAt: new Date(stoppedAt.getTime() - 40_000),
      contextSnapshot: { issueId: taskId, taskId } }).returning();
    const evidence = { runId: old!.id, automaticRecovery: { policy: "preserve_without_replay_v1", runId: old!.id, replay: "blocked",
      actionOutcome: "unknown", recordedAt: stoppedAt.toISOString() } };
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: taskId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${old!.id}`, status: "resolved",
      outcome: "blocked", ownerType: "system", resolvedAt: stoppedAt, createdAt: stoppedAt, updatedAt: stoppedAt, attemptCount: 1,
      nextAction: "Press Retry to continue from the last saved version in a new workspace.", evidence }).returning();
    // The reassign's queued assignment run for A1, with its bound wake.
    const [assignWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", triggerDetail: "system",
      reason: "issue_assigned", status: "queued", requestedByActorType: "user", requestedByActorId: "board-user",
      payload: { issueId: taskId } }).returning();
    const [queued] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", invocationSource: "assignment",
      wakeupRequestId: assignWake!.id, createdAt: new Date(Date.now() - 20_000), contextSnapshot: { issueId: taskId, taskId,
        wakeReason: "issue_assigned" } }).returning();
    await db.update(agentWakeupRequests).set({ runId: queued!.id }).where(eq(agentWakeupRequests.id, assignWake!.id));
    const commentId = await personMessage(f, { ageMs: 10_000 });
    const holdId = await pause(f);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued!.id)))[0]!.status).toBe("cancelled");
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ commentIds: [commentId] });
    await release(f, holdId);
    await settle(f);
    // While A2's hold stands nothing runs, and the message stays owed.
    expect(await getExecutionBlocker(db, companyId, taskId)).toMatchObject({ recoveryActionId: hold!.id });
    expect((await carried(companyId, commentId)).runs).toEqual([]);
    // A2's workspace is restored; the hold releases. No release or settlement follows: only the sweep.
    const recoveryOp = randomUUID(), finishedAt = new Date();
    await db.insert(workspaceOperations).values([
      { id: recoveryOp, companyId, issueId: taskId, heartbeatRunId: old!.id, phase: "workspace_recovery", status: "succeeded",
        metadata: { recoveryActionId: hold!.id }, finishedAt },
      { companyId, issueId: taskId, heartbeatRunId: old!.id, phase: "workspace_finalize", status: "succeeded",
        metadata: { owningService: "workspace_recovery", preservationOperationIds: [recoveryOp] }, finishedAt },
    ]);
    await db.update(issueRecoveryActions).set({ updatedAt: finishedAt, evidence: { ...evidence,
      workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" },
      systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, sourceRunId: old!.id, state: "complete",
        preservationOperationIds: [recoveryOp] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: old!.id, status: "recovered" } } })
      .where(eq(issueRecoveryActions.id, hold!.id));
    expect(await getExecutionBlocker(db, companyId, taskId)).toBeNull();
    await settle(f, 3);
    await expectOneRun(companyId, commentId);
    expect((await member(f, holdId))!.returnedCommentIds).toMatchObject({ settled: "delivered" });
    await settle(f);
    await expectOneRun(companyId, commentId);
  }, 90_000);
});
