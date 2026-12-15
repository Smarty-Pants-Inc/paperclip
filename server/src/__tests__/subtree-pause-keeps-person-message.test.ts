import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { issueRoutes } from "../routes/issues.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { deliverPendingPauseResumes, resumePauseInterruptedWork } from "../services/issue-tree-resume.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { deliverConversationComments, prepareConversationTurn } from "../services/agent-conversations.js";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { deferredWorkIntentWait, saveUndeliveredUserComments } from "../services/work-intent-outbox.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's message already waiting when a subtree pause starts. Upstream refuses a person's message to a paused
// task ("Resume it before sending a message"), so a person's message is not worked on in a paused tree until it is
// resumed. The pause's wake sweep used to cancel a message that was already waiting, so it was never answered at all.
// Now the pause keeps it, holds it through the pause, and it is answered once after the release. An agent's comment
// still passes the pause as before. Driven through the real hold routes (pause and release over HTTP, with their run Stops and wake
// sweep) on a real database with the production tree control, resume pass, worker pass and heartbeat admission.
// Nothing is mocked. Process run admission is closed, so an admitted wake stays a queued run read from its row.
// The messages are written by "alice" and "bob"; the operator who pauses and releases is "operator".
//
// NOTES, not tests: two fixture shapes are stranded on the base line with no pause at all, so a pause cannot be
// what they test.
//   - A message saved directly as a deferred receipt (no execution wait recorded) on a task handed over from another
//     agent whose stopped run is held for its files: the receipt is never admitted, pause or not.
//   - The same receipt while the new agent's queued run holds the task's execution lock: likewise never admitted.
// A message sent through admission on a handed-over task waits as "source_unavailable" on this line (the
// handover deferral was reverted), which a restore does not re-admit either; the execution-recovery case below
// uses the same agent's own held run instead.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a subtree pause keeps a person's waiting message", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("subtree-pause-keeps-person-message-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => { resetProcessRunAdmissionForTests(); await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const wakeup = (agentId: string, opts: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1]) => heartbeat.wakeup(agentId, opts);
  const system = { actorType: "system" as const, actorId: "system" };
  const OPERATOR = "operator";

  function app(companyId: string) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: OPERATOR, companyIds: [companyId],
        source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    server.use("/api", issueTreeControlRoutes(db));
    server.use(errorHandler);
    return server;
  }

  /** The real comment route, as a person on the board sends a message. */
  async function routeComment(f: Fixture, author: string) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: author, companyIds: [f.companyId],
        source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    server.use("/api", issueRoutes(db, {} as never));
    server.use(errorHandler);
    return request(server).post(`/api/issues/${f.taskId}/comments`).send({ body: `Sent by ${author} through the route.` });
  }

  type Fixture = { companyId: string; agentId: string; rootId: string; taskId: string };

  async function seedTask(agent: Partial<typeof agents.$inferInsert> = {}): Promise<Fixture> {
    const companyId = randomUUID(), agentId = randomUUID(), rootId = randomUUID(), taskId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "idle", adapterType: "process", ...agent });
    await db.insert(issues).values({ id: rootId, companyId, title: "Root", status: "todo", priority: "medium" });
    await db.insert(issues).values({ id: taskId, companyId, parentId: rootId, title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: "alice" });
    return { companyId, agentId, rootId, taskId };
  }

  /** A person's comment and its saved waiting wake (a deferred receipt with no run). */
  async function waitingMessage(f: Fixture, author: string) {
    const commentId = randomUUID(), requestedAt = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: author, body: `A message from ${author}.`, createdAt: requestedAt, updatedAt: requestedAt });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: author, requestedAt, idempotencyKey: `issue-comment:${commentId}`,
      payload: { issueId: f.taskId, commentId, _paperclipWakeContext: { issueId: f.taskId, taskId: f.taskId, source: "issue.comment",
        wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    return commentId;
  }

  /** A person's comment sent now, through heartbeat admission, as the comment route sends it. */
  async function sendComment(f: Fixture, author: string) {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: author, body: `Sent by ${author}.` });
    await wakeForComment(f, commentId, author);
    return commentId;
  }

  /** The comment route's wake for a comment it already accepted, as heartbeat admission receives it. */
  async function wakeForComment(f: Fixture, commentId: string, author: string) {
    await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.taskId, commentId }, requestedByActorType: "user", requestedByActorId: author,
      idempotencyKey: `issue-comment:${commentId}`,
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", commentId,
        wakeCommentId: commentId, wakeCommentIds: [commentId] } }).catch(() => null);
  }

  /** A parked task Retry (saved, not yet admitted) of the task's failed run. */
  async function parkedRetry(f: Fixture, sourceRunId: string) {
    const retryId = randomUUID();
    await db.insert(agentWakeupRequests).values({ id: retryId, companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "task_retry", idempotencyKey: `task-retry:${randomUUID()}`, requestedByActorType: "user",
      requestedByActorId: "bob", status: "deferred_issue_execution", payload: { issueId: f.taskId, taskRetry: {
        schema: "paperclip.task-retry.v1", generationId: retryId, sourceRunId, actorId: "bob",
        actorSource: "local_implicit", strategy: "evaluate" } } });
    await heartbeat.resumeTaskRetry(f.companyId, retryId);
    return retryId;
  }

  async function failedRun(f: Fixture) {
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed",
      invocationSource: "on_demand", startedAt: new Date(Date.now() - 200_000), finishedAt: new Date(Date.now() - 180_000),
      createdAt: new Date(Date.now() - 200_000), contextSnapshot: { issueId: f.taskId, taskId: f.taskId } }).returning();
    return source!;
  }

  /** Another agent's comment on the task, sent now through heartbeat admission. */
  async function sendAgentComment(f: Fixture, authorAgentId: string) {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "agent",
      authorAgentId, body: "A note from another agent." });
    await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.taskId, commentId }, requestedByActorType: "agent", requestedByActorId: authorAgentId,
      idempotencyKey: `issue-comment:${commentId}`,
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", commentId,
        wakeCommentId: commentId, wakeCommentIds: [commentId] } });
    return commentId;
  }

  async function pause(f: Fixture, rootId = f.rootId) {
    const res = await request(app(f.companyId)).post(`/api/issues/${rootId}/tree-holds`).send({ mode: "pause", reason: "operator pause" });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
    return res.body.hold.id as string;
  }

  async function release(f: Fixture, holdId: string, options: { wakeAgents?: boolean; wakeFailures?: boolean; rootId?: string } = {}) {
    const res = await request(app(f.companyId)).post(`/api/issues/${options.rootId ?? f.rootId}/tree-holds/${holdId}/release`)
      .send({ reason: "operator resumed", ...(options.wakeAgents ? { metadata: { wakeAgents: true } } : {}) });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
    if (!options.wakeFailures) expect(res.body.wakeFailures).toBeUndefined();
    return res.body;
  }

  /** A worker pass two minutes later: every saved receipt of the company is due again. */
  async function workerPass(companyId: string) {
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
  }

  /** Drain passes: the pause-resume delivery and the deferred-receipt worker. */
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
    // A coalesced wake was merged into another wake, which carries its messages; it waits for nothing itself.
    const waiting = wakes.filter(wake => !wake.runId && !["cancelled", "skipped", "failed", "completed", "coalesced"].includes(wake.status));
    const trace = JSON.stringify(wakes.map(wake => [wake.status, wake.reason, wake.requestedByActorId, wake.runId, wake.error,
      (wake.payload as { executionWait?: { reason?: string } } | null)?.executionWait?.reason ?? null]));
    return { runs, wakes, waiting, trace };
  }

  /** Exactly one run carries the comment, nothing else waits with it, and that run's own wake is the author's. */
  async function expectAnsweredOnce(f: Fixture, commentId: string, author: string) {
    const { runs, waiting, trace } = await carried(f.companyId, commentId);
    expect(runs, trace).toHaveLength(1);
    expect(waiting, trace).toEqual([]);
    const [own] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, runs[0]!.wakeupRequestId!));
    expect(own, JSON.stringify(own)).toMatchObject({ requestedByActorType: "user", requestedByActorId: author });
    return runs[0]!;
  }

  async function expectNeverAnswered(f: Fixture, commentId: string) {
    const { runs, trace } = await carried(f.companyId, commentId);
    expect(runs, trace).toEqual([]);
  }

  async function personWake(f: Fixture, commentId: string) {
    const [keyed] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.idempotencyKey, `issue-comment:${commentId}`)));
    if (keyed) return keyed;
    // The comment route saves its wake without that key: the person's wake that carries the comment.
    const wakes = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.requestedByActorType, "user")))).filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));
    return wakes[0]!;
  }


  /** Over several drain passes during the pause, nothing answers the message and its wake stays kept. */
  async function expectHeldDuringPause(f: Fixture, commentId: string, passes = 3) {
    for (let pass = 0; pass < passes; pass += 1) {
      await settle(f);
      const { runs, trace } = await carried(f.companyId, commentId);
      expect(runs, `pass ${pass + 1} during the pause: ${trace}`).toEqual([]);
      await expectKept(f, commentId);
    }
  }

  /** After the release: exactly one run carries the message, not as a pause interaction, nothing else waits with it,
   * and further drains never answer it again. The run is the message's own wake, or a release or Retry wake that
   * took the waiting message with it. */
  async function expectAnsweredOnceAfterRelease(f: Fixture, commentId: string, passes = 2) {
    const once = async () => {
      const { runs, waiting, trace } = await carried(f.companyId, commentId);
      expect(runs, trace).toHaveLength(1);
      expect(waiting, trace).toEqual([]);
      return runs[0]!;
    };
    const after = await once();
    expect(after.contextSnapshot?.treeHoldInteraction, JSON.stringify(after.contextSnapshot)).not.toBe(true);
    for (let pass = 0; pass < passes; pass += 1) await settle(f);
    expect((await once()).id).toBe(after.id);
    return after;
  }

  /** The pause kept the person's waiting wake. */
  async function expectKept(f: Fixture, commentId: string) {
    const wake = await personWake(f, commentId);
    expect(wake.status, JSON.stringify([wake.status, wake.error])).not.toBe("cancelled");
  }

  async function rowCounts(companyId: string) {
    const [wakes] = await db.$client`select count(*)::int as n from agent_wakeup_requests where company_id = ${companyId}`;
    const [acts] = await db.$client`select count(*)::int as n from activity_log where company_id = ${companyId}`;
    const [runs] = await db.$client`select count(*)::int as n from heartbeat_runs where company_id = ${companyId}`;
    return { wakes: wakes!.n as number, activity: acts!.n as number, runs: runs!.n as number };
  }

  /** An earlier finished run of the task. */
  async function priorRun(f: Fixture) {
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      invocationSource: "on_demand", startedAt: new Date(Date.now() - 300_000), finishedAt: new Date(Date.now() - 290_000),
      createdAt: new Date(Date.now() - 300_000), contextSnapshot: { issueId: f.taskId, taskId: f.taskId } });
  }

  /** The task's live run holding its execution lock (a legacy process run: its Stop leaves a reconciliation). */
  async function liveRun(f: Fixture) {
    const [live] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
      invocationSource: "on_demand", startedAt: new Date(Date.now() - 90_000), createdAt: new Date(Date.now() - 90_000),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId } }).returning();
    await db.update(issues).set({ executionRunId: live!.id }).where(eq(issues.id, f.taskId));
    return live!;
  }

  for (const wakeAgents of [false, true]) {
    it(`a waiting message is held through the pause and answered once after the release (${wakeAgents ? "Wake affected agents" : "release alone"})`, async () => {
      const f = await seedTask();
      await priorRun(f);
      const commentId = await waitingMessage(f, "alice");
      const holdId = await pause(f);
      await expectKept(f, commentId);
      await expectHeldDuringPause(f, commentId);
      await release(f, holdId, { wakeAgents });
      await settle(f);
      await expectAnsweredOnceAfterRelease(f, commentId);
    }, 60_000);
  }

  for (const wakeAgents of [false, true]) {
    it(`a message deferred behind a run that has since ended, no live run at the pause: held through the pause, answered once after the release (${wakeAgents ? "Wake affected agents" : "release alone"})`, async () => {
      const f = await seedTask();
      const live = await liveRun(f);
      // Sent through the comment route while the run holds the task: admission defers it behind that run.
      const sent = await routeComment(f, "alice");
      expect(sent.status, JSON.stringify(sent.body)).toBeLessThan(300);
      const commentId = sent.body.id as string;
      // The route wakes the agent after it answers; wait for that wake.
      for (let tries = 0; tries < 50 && !(await personWake(f, commentId)); tries += 1) await new Promise(r => setTimeout(r, 100));
      expect((await personWake(f, commentId)).status).toBe("deferred_issue_execution");
      // The run ends and releases the task; no live run is left when the pause starts.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, live.id));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
      const holdId = await pause(f);
      await expectKept(f, commentId);
      await expectHeldDuringPause(f, commentId);
      await release(f, holdId, { wakeAgents });
      await settle(f, 3);
      await expectAnsweredOnceAfterRelease(f, commentId);
    }, 60_000);
  }

  it("a message waiting on execution recovery: no rows while paused or blocked; one run as its author once recovery clears", async () => {
    const f = await seedTask();
    // An older run of the task awaits verification: execution recovery holds the task.
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "failed", finishedAt: new Date(Date.now() - 200_000), createdAt: new Date(Date.now() - 300_000),
      contextSnapshot: { issueId: f.taskId } }).returning();
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: source!.id, evidence: { runId: source!.id },
      nextAction: "Verify execution outcome" }).returning();
    expect(await getExecutionBlocker(db, f.companyId, f.taskId)).toMatchObject({ recoveryActionId: action!.id });
    const commentId = await sendComment(f, "alice");
    expect((await personWake(f, commentId))).toMatchObject({ status: "deferred_issue_execution",
      payload: { executionWait: { reason: "execution_recovery", recoveryActionId: action!.id } } });
    const holdId = await pause(f);
    await expectKept(f, commentId);
    await settle(f);
    const paused = await rowCounts(f.companyId);
    await settle(f, 3);
    expect(await rowCounts(f.companyId), "no rows per pass while paused and blocked").toEqual(paused);
    await expectNeverAnswered(f, commentId);
    await release(f, holdId);
    await settle(f);
    const blocked = await rowCounts(f.companyId);
    await settle(f, 3);
    expect(await rowCounts(f.companyId), "no rows per pass while blocked").toEqual(blocked);
    await expectNeverAnswered(f, commentId);
    // Recovery clears: the older run is verified.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
      .where(eq(issueRecoveryActions.id, action!.id));
    expect(await getExecutionBlocker(db, f.companyId, f.taskId)).toBeNull();
    await settle(f, 3);
    await expectAnsweredOnce(f, commentId, "alice");
    await settle(f);
    await expectAnsweredOnce(f, commentId, "alice");
  }, 120_000);

  it("execution recovery clears during the pause: still held through the pause; answered once after the release", async () => {
    const f = await seedTask();
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "failed", finishedAt: new Date(Date.now() - 200_000), createdAt: new Date(Date.now() - 300_000),
      contextSnapshot: { issueId: f.taskId } }).returning();
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: source!.id, evidence: { runId: source!.id },
      nextAction: "Verify execution outcome" }).returning();
    const commentId = await sendComment(f, "alice");
    expect((await personWake(f, commentId))).toMatchObject({ status: "deferred_issue_execution",
      payload: { executionWait: { reason: "execution_recovery" } } });
    const holdId = await pause(f);
    await expectKept(f, commentId);
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
      .where(eq(issueRecoveryActions.id, action!.id));
    expect(await getExecutionBlocker(db, f.companyId, f.taskId)).toBeNull();
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId);
    await settle(f, 3);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 90_000);

  it("behind a run the pause stops: answered exactly once, riding the single restart", async () => {
    const f = await seedTask();
    const live = await liveRun(f);
    const commentId = await sendComment(f, "alice");
    expect((await personWake(f, commentId)).status).toBe("deferred_issue_execution");
    const holdId = await pause(f);
    await expectKept(f, commentId);
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId);
    // The stopped legacy run's reconciliation settles; the executor's settlement then resumes the task.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.taskId), eq(issueRecoveryActions.status, "active")));
    expect(await getExecutionBlocker(db, f.companyId, f.taskId)).toBeNull();
    await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.taskId], actor: system, wakeup });
    await settle(f, 3);
    const { runs, waiting, trace } = await carried(f.companyId, commentId);
    expect(runs, trace).toHaveLength(1);
    expect(waiting, trace).toEqual([]);
    const restarts = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .filter(run => run.contextSnapshot?.interruptedRunId === live.id && run.status !== "cancelled");
    expect(restarts.map(run => run.id), trace).toEqual([runs[0]!.id]);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);

  it("an agent Pause stacked on a task pause that stopped the run: held, never counted delivered by a cancelled receipt; answered once", async () => {
    const f = await seedTask();
    const live = await liveRun(f);
    const commentId = await sendComment(f, "alice");
    const holdId = await pause(f);
    await db.update(agents).set({ status: "paused", lifecycleState: "pausing", lifecycleHolds: ["manual"],
      lifecycleOperation: { pauseCause: { holds: ["manual"] } } as never }).where(eq(agents.id, f.agentId));
    await heartbeat.agentInvocationStopBlocker([f.agentId], "Agent lifecycle stop requested", { preservePauseDeferred: true });
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId, { wakeFailures: true });
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.taskId), eq(issueRecoveryActions.status, "active")));
    await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.taskId], actor: system, wakeup }).catch(() => null);
    await settle(f, 2);
    await expectNeverAnswered(f, commentId);
    // Still owed: some receipt or a restart that has not run carries it; nothing counted it delivered.
    const owed = await carried(f.companyId, commentId);
    expect(owed.waiting.length + owed.runs.length, owed.trace).toBeGreaterThan(0);
    await db.update(agents).set({ status: "idle", lifecycleState: "ready", lifecycleHolds: [], lifecycleOperation: null })
      .where(eq(agents.id, f.agentId));
    await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.taskId], actor: system, wakeup });
    await settle(f, 3);
    const after = await expectAnsweredOnceAfterRelease(f, commentId);
    expect(after.contextSnapshot?.interruptedRunId === live.id || after.contextSnapshot?.interruptedRunId === undefined).toBe(true);
  }, 90_000);

  it("a paused agent: no rows per pass while paused; one run after it is unpaused", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    await expectKept(f, commentId);
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    await settle(f);
    const paused = await rowCounts(f.companyId);
    for (let pass = 0; pass < 5; pass += 1) await settle(f);
    expect(await rowCounts(f.companyId), "no rows per pass during the pause").toEqual(paused);
    await release(f, holdId, { wakeFailures: true });
    await settle(f);
    const released = await rowCounts(f.companyId);
    for (let pass = 0; pass < 5; pass += 1) await settle(f);
    expect(await rowCounts(f.companyId), "no rows per pass after the release").toEqual(released);
    await expectNeverAnswered(f, commentId);
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await settle(f);
    await expectAnsweredOnce(f, commentId, "alice");
  }, 90_000);

  it("a parked Retry is not superseded by the kept message", async () => {
    const f = await seedTask();
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed",
      invocationSource: "on_demand", startedAt: new Date(Date.now() - 200_000), finishedAt: new Date(Date.now() - 180_000),
      createdAt: new Date(Date.now() - 200_000), contextSnapshot: { issueId: f.taskId, taskId: f.taskId } }).returning();
    const commentId = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    const retryId = randomUUID();
    await db.insert(agentWakeupRequests).values({ id: retryId, companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "task_retry", idempotencyKey: `task-retry:${randomUUID()}`, requestedByActorType: "user",
      requestedByActorId: "bob", status: "deferred_issue_execution", payload: { issueId: f.taskId, taskRetry: {
        schema: "paperclip.task-retry.v1", generationId: retryId, sourceRunId: source!.id, actorId: "bob",
        actorSource: "local_implicit", strategy: "evaluate" } } });
    await heartbeat.resumeTaskRetry(f.companyId, retryId);
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId);
    await settle(f);
    const [retried] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retryId));
    expect(retried!.error, JSON.stringify(retried)).not.toBe("task_retry_superseded");
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 90_000);

  for (const first of ["outer", "inner"] as const) {
    it(`a nested pause holds it until both are released, then answers it once (${first} released first)`, async () => {
      const f = await seedTask();
      await priorRun(f);
      const commentId = await waitingMessage(f, "alice");
      const outer = await pause(f);
      const inner = await pause(f, f.taskId);
      await expectKept(f, commentId);
      await expectHeldDuringPause(f, commentId);
      if (first === "outer") await release(f, outer);
      else await release(f, inner, { rootId: f.taskId });
      await expectHeldDuringPause(f, commentId);
      if (first === "outer") await release(f, inner, { rootId: f.taskId });
      else await release(f, outer);
      await settle(f);
      await expectAnsweredOnceAfterRelease(f, commentId);
    }, 60_000);
  }

  for (const order of ["task Resume, then agent Resume", "agent Resume, then task Resume"] as const) {
    it(`an agent Pause with a subtree pause keeps it: answered once after both lift (${order})`, async () => {
      const f = await seedTask();
      await priorRun(f);
      const commentId = await waitingMessage(f, "alice");
      const holdId = await pause(f);
      await db.update(agents).set({ status: "paused", lifecycleState: "pausing", lifecycleHolds: ["manual"],
        lifecycleOperation: { pauseCause: { holds: ["manual"] } } as never }).where(eq(agents.id, f.agentId));
      await heartbeat.agentInvocationStopBlocker([f.agentId], "Agent lifecycle stop requested", { preservePauseDeferred: true });
      await expectKept(f, commentId);
      const resumeAgent = () => db.update(agents).set({ status: "idle", lifecycleState: "ready", lifecycleHolds: [], lifecycleOperation: null })
        .where(eq(agents.id, f.agentId));
      if (order === "task Resume, then agent Resume") await release(f, holdId, { wakeFailures: true });
      else await resumeAgent();
      for (let pass = 0; pass < 3; pass += 1) {
        await settle(f);
        // Still owed while the other hold stands: never answered, and never counted delivered by a cancelled receipt.
        const owed = await carried(f.companyId, commentId);
        expect(owed.runs, owed.trace).toEqual([]);
        expect(owed.waiting.length, owed.trace).toBeGreaterThan(0);
      }
      if (order === "task Resume, then agent Resume") await resumeAgent();
      else await release(f, holdId);
      await settle(f);
      await expectAnsweredOnceAfterRelease(f, commentId);
    }, 60_000);
  }

  it("execution recovery resolved during the pause while another blocker stands: no 'press Retry' notice during the pause", async () => {
    const f = await seedTask();
    const runs = await db.insert(heartbeatRuns).values([0, 1].map(index => ({ companyId: f.companyId, agentId: f.agentId,
      status: "failed", finishedAt: new Date(Date.now() - 200_000 + index), createdAt: new Date(Date.now() - 300_000 + index),
      contextSnapshot: { issueId: f.taskId } }))).returning();
    const [first] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: runs[0]!.id, evidence: { runId: runs[0]!.id },
      nextAction: "Verify execution outcome" }).returning();
    const commentId = await sendComment(f, "alice");
    expect(await personWake(f, commentId)).toMatchObject({ payload: { executionWait: { reason: "execution_recovery", recoveryActionId: first!.id } } });
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date() })
      .where(eq(issueRecoveryActions.id, first!.id));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.taskId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: runs[1]!.id, evidence: { runId: runs[1]!.id },
      nextAction: "Verify execution outcome" });
    await pause(f);
    expect(await getExecutionBlocker(db, f.companyId, f.taskId)).not.toBeNull();
    await settle(f, 2);
    const notices = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.taskId)))
      .filter(comment => comment.body.startsWith("Couldn't answer your message"));
    expect(notices.map(comment => comment.body)).toEqual([]);
    await expectNeverAnswered(f, commentId);
  }, 60_000);

  it("drain passes during and after the pause: none answers it during the pause, and it is answered once after", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    await expectHeldDuringPause(f, commentId, 5);
    await release(f, holdId);
    for (let pass = 0; pass < 3; pass += 1) await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId, 3);
  }, 60_000);

  it("a pause that commits while the worker reconsiders a saved message, after its first check and before the task's admission lock: no run during the pause; answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "A message whose wake was lost.", createdAt: at, updatedAt: at });
    // Saved as the reconciler saves a message whose wake was lost; the worker's pass sends it again with the
    // receipt's own id and no queued-comment id.
    const receiptId = await saveUndeliveredUserComments(db, { companyId: f.companyId, issueId: f.taskId, agentId: f.agentId,
      commentIds: [commentId], allowedStatuses: ["todo"],
      executionWait: deferredWorkIntentWait("wake_lost", "This message's wake was lost; it is sent now.") });
    expect(receiptId).toBeTruthy();
    // The pause commits after admission's first hold check (no pause yet) and before admission takes the task's lock.
    let holdId: string | undefined;
    const racing = heartbeatService(db, { beforeIssueWakeAdmission: async ({ issueId, executionWaitRequestId }) => {
      if (holdId || issueId !== f.taskId || executionWaitRequestId !== receiptId) return;
      holdId = await pause(f);
    } });
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(eq(agentWakeupRequests.id, receiptId!));
    await racing.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(holdId, "the pause committed inside the reconsidering pass").toBeDefined();
    // No run was inserted during the pause, and the receipt is kept as it was.
    const raced = await carried(f.companyId, commentId);
    expect(raced.runs, raced.trace).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).map(run => run.status))
      .toEqual(["succeeded"]);
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receiptId!));
    expect(receipt, JSON.stringify(receipt)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId!);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);

  it("a pause and an agent's queued run both arrive while the worker reconsiders a saved message, before the task's admission lock: the message is not coalesced into that run; answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const reviewerId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Reviewer", status: "idle", adapterType: "process" });
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "A message whose wake was lost.", createdAt: at, updatedAt: at });
    const receiptId = await saveUndeliveredUserComments(db, { companyId: f.companyId, issueId: f.taskId, agentId: f.agentId,
      commentIds: [commentId], allowedStatuses: ["todo"],
      executionWait: deferredWorkIntentWait("wake_lost", "This message's wake was lost; it is sent now.") });
    expect(receiptId).toBeTruthy();
    // After admission's first hold check (no pause yet) and before its task lock: the pause commits, and an agent's
    // comment sent during the pause queues its interaction run, which now holds the task.
    let holdId: string | undefined, fromAgent: string | undefined;
    const racing = heartbeatService(db, { beforeIssueWakeAdmission: async ({ issueId, executionWaitRequestId }) => {
      if (holdId || issueId !== f.taskId || executionWaitRequestId !== receiptId) return;
      holdId = await pause(f);
      fromAgent = await sendAgentComment(f, reviewerId);
    } });
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(eq(agentWakeupRequests.id, receiptId!));
    await racing.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(holdId, "the pause committed inside the reconsidering pass").toBeDefined();
    const agentRuns = (await carried(f.companyId, fromAgent!)).runs;
    expect(agentRuns, (await carried(f.companyId, fromAgent!)).trace).toHaveLength(1);
    // Neither the agent's run nor any other run carries the person's message, and its receipt is kept as it was.
    const raced = await carried(f.companyId, commentId);
    expect(raced.runs, raced.trace).toEqual([]);
    expect(JSON.stringify(agentRuns[0]!.contextSnapshot)).not.toContain(commentId);
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receiptId!));
    expect(receipt, JSON.stringify(receipt)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    // The agent's turn ends during the pause.
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, agentRuns[0]!.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId!);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);

  it("an agent's comment sent during the pause still runs as an interaction; the person's waiting message waits for the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const reviewerId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Reviewer", status: "idle", adapterType: "process" });
    const personal = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    const fromAgent = await sendAgentComment(f, reviewerId);
    const agentRuns = (await carried(f.companyId, fromAgent)).runs;
    expect(agentRuns, (await carried(f.companyId, fromAgent)).trace).toHaveLength(1);
    expect(agentRuns[0]!.contextSnapshot?.treeHoldInteraction).toBe(true);
    expect(agentRuns[0]!.contextSnapshot?.wakeCommentIds).not.toContain(personal);
    const { runs: personRuns, trace } = await carried(f.companyId, personal);
    expect(personRuns, trace).toEqual([]);
    // The agent's turn ends during the pause; the release drain behind it keeps the person's message.
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, agentRuns[0]!.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
    await expectHeldDuringPause(f, personal);
    await release(f, holdId);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, personal);
  }, 60_000);

  for (const kind of ["deleted", "returned by a Stop"] as const) {
    for (const earlier of [false, true]) {
      it(`never answers a waiting message ${kind} during the pause (${earlier ? "after an earlier run" : "first message"})`, async () => {
        const f = await seedTask();
        if (earlier) await priorRun(f);
        const commentId = await waitingMessage(f, "alice");
        const holdId = await pause(f);
        if (kind === "deleted") await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, commentId));
        else await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "cancelled", finishedAt: new Date(),
          contextSnapshot: { issueId: f.taskId }, resultJson: { personStop: { requestedAt: new Date().toISOString(), returned: [commentId] } } });
        await settle(f);
        await release(f, holdId);
        await settle(f);
        await expectNeverAnswered(f, commentId);
      }, 60_000);
    }
  }

  async function cancel(f: Fixture, rootId: string) {
    const res = await request(app(f.companyId)).post(`/api/issues/${rootId}/tree-holds`).send({ mode: "cancel", reason: "operator cancel" });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
    return res.body.hold.id as string;
  }

  it("a subtree cancel still cancels a waiting message", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    await cancel(f, f.rootId);
    expect(await personWake(f, commentId)).toMatchObject({ status: "cancelled" });
    await settle(f);
    await expectNeverAnswered(f, commentId);
  }, 60_000);

  it("a cancel inside a paused tree still cancels a waiting message", async () => {
    const f = await seedTask();
    await priorRun(f);
    await pause(f);
    const commentId = await waitingMessage(f, "alice");
    await cancel(f, f.taskId);
    expect(await personWake(f, commentId)).toMatchObject({ status: "cancelled" });
    await settle(f);
    await expectNeverAnswered(f, commentId);
  }, 60_000);

  for (const wakeAgents of [false, true]) {
    it(`a comment accepted just before the pause whose wake arrives during it: saved (not dropped), held, answered once after the release; a parked Retry is not superseded (${wakeAgents ? "Wake affected agents" : "release alone"})`, async () => {
      const f = await seedTask();
      const source = await failedRun(f);
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
        authorUserId: "alice", body: "Accepted just before the pause.", createdAt: new Date(Date.now() - 1_000) });
      const holdId = await pause(f);
      await wakeForComment(f, commentId, "alice");
      const saved = await personWake(f, commentId);
      expect(saved, JSON.stringify(saved)).toMatchObject({ status: "deferred_issue_execution",
        payload: { executionWait: { reason: "issue_tree_hold_active" } } });
      const retryId = await parkedRetry(f, source.id);
      await expectHeldDuringPause(f, commentId);
      await release(f, holdId, { wakeAgents });
      await settle(f);
      const [retried] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retryId));
      const answered = await expectAnsweredOnceAfterRelease(f, commentId);
      if (!wakeAgents) {
        expect(retried!.error, JSON.stringify(retried)).not.toBe("task_retry_superseded");
        expect(retried!.status, JSON.stringify(retried)).not.toBe("skipped");
      } else {
        // "Wake affected agents" starts the task itself, which supersedes a parked Retry with or without any
        // message (existing behaviour). The message rides that release wake; its own wake never supersedes it.
        expect(answered.contextSnapshot?.wakeReason, JSON.stringify(retried)).toBe("issue_tree_resumed");
      }
    }, 90_000);
  }

  it("a queued run for a held message that reaches its claim during the pause: refused, its message saved, answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "Queued just before the pause.", createdAt: at, updatedAt: at });
    const holdId = await pause(f);
    // A run admitted just before the hold committed, which the pause's Stop did not see.
    const context = { issueId: f.taskId, taskId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", commentId,
      wakeCommentId: commentId, wakeCommentIds: [commentId] };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: "alice",
      idempotencyKey: `issue-comment:${commentId}`, payload: { issueId: f.taskId, commentId } }).returning();
    const [queued] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "queued",
      invocationSource: "on_demand", triggerDetail: "manual", wakeupRequestId: wake!.id, contextSnapshot: context }).returning();
    await db.update(agentWakeupRequests).set({ runId: queued!.id }).where(eq(agentWakeupRequests.id, wake!.id));
    resetProcessRunAdmissionForTests();
    try {
      await heartbeat.resumeQueuedRunsAfterDrain({ companyId: f.companyId, agentId: f.agentId });
    } finally {
      closeProcessRunAdmission();
    }
    const [claimed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued!.id));
    expect(claimed!.status, JSON.stringify([claimed!.status, claimed!.error])).toBe("cancelled");
    for (let pass = 0; pass < 3; pass += 1) {
      await settle(f);
      const { runs, waiting, trace } = await carried(f.companyId, commentId);
      expect(runs, `pass ${pass + 1} during the pause: ${trace}`).toEqual([]);
      expect(waiting.length, trace).toBeGreaterThan(0);
    }
    await release(f, holdId);
    await settle(f, 3);
    // One owner: the release restarts the refused run once, and that restart takes the saved message with it.
    const answered = await expectAnsweredOnceAfterRelease(f, commentId);
    expect(answered.contextSnapshot?.interruptedRunId, JSON.stringify(answered.contextSnapshot)).toBe(queued!.id);
  }, 90_000);

  it("Agent Chat: a queued chat run for a held message that reaches its claim during the pause: refused, its message kept for the chat, answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    await db.update(issues).set({ conversationAgentId: f.agentId, conversationUserId: "alice", conversationState: "active" } as never)
      .where(eq(issues.id, f.taskId));
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "A chat message queued just before the pause.", origin: "comment", clientRequestId: randomUUID(),
      createdAt: at, updatedAt: at } as never);
    const holdId = await pause(f);
    // The chat's run, admitted just before the hold committed, which the pause's Stop did not see.
    const context = { issueId: f.taskId, taskId: f.taskId, taskKey: f.taskId, source: "issue.comment", wakeReason: "issue_commented",
      commentId, wakeCommentId: commentId, wakeCommentIds: [commentId], conversationSessionGeneration: 0 };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: "alice",
      idempotencyKey: `conversation-comment:${commentId}`, payload: { issueId: f.taskId, commentId } }).returning();
    const [queued] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "queued",
      invocationSource: "on_demand", triggerDetail: "manual", wakeupRequestId: wake!.id, contextSnapshot: context }).returning();
    await db.update(agentWakeupRequests).set({ runId: queued!.id }).where(eq(agentWakeupRequests.id, wake!.id));
    resetProcessRunAdmissionForTests();
    try {
      await heartbeat.resumeQueuedRunsAfterDrain({ companyId: f.companyId, agentId: f.agentId });
    } finally {
      closeProcessRunAdmission();
    }
    const [claimed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued!.id));
    expect(claimed!.status, JSON.stringify([claimed!.status, claimed!.error])).toBe("cancelled");
    for (let pass = 0; pass < 3; pass += 1) {
      await settle(f);
      const { runs, waiting, trace } = await carried(f.companyId, commentId);
      expect(runs, `pass ${pass + 1} during the pause: ${trace}`).toEqual([]);
      expect(waiting.length, `pass ${pass + 1} during the pause, still owed: ${trace}`).toBeGreaterThan(0);
    }
    await release(f, holdId);
    await settle(f);
    // The release restarts the refused run once (as for any run a pause refused); the chat message waits behind that
    // restart on its own wake, then is answered once.
    const restarts = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .filter(run => run.contextSnapshot?.interruptedRunId === queued!.id && run.status !== "cancelled");
    expect(restarts.length).toBeLessThanOrEqual(1);
    for (const restart of restarts) {
      expect(JSON.stringify(restart.contextSnapshot)).not.toContain(commentId);
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, restart.id));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
    }
    await settle(f, 3);
    const answered = await expectAnsweredOnceAfterRelease(f, commentId);
    // The chat's own wake (its outbox key) is the receipt that run answered.
    const [own] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect(own, JSON.stringify(own)).toMatchObject({ runId: answered.id, idempotencyKey: `conversation-comment:${commentId}` });
  }, 90_000);

  it("the comment route refuses a person's new message while the task is paused; the waiting one is answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    const refused = await routeComment(f, "bob");
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);

  for (const kind of ["deleted", "returned by a Stop"] as const) {
    it(`a comment accepted just before the pause whose wake arrives during it, then ${kind} during the pause, is never answered`, async () => {
      const f = await seedTask();
      await priorRun(f);
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
        authorUserId: "alice", body: "Accepted just before the pause.", createdAt: new Date(Date.now() - 1_000) });
      const holdId = await pause(f);
      await wakeForComment(f, commentId, "alice");
      expect((await personWake(f, commentId)).status).toBe("deferred_issue_execution");
      if (kind === "deleted") await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, commentId));
      else await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "cancelled", finishedAt: new Date(),
        contextSnapshot: { issueId: f.taskId }, resultJson: { personStop: { requestedAt: new Date().toISOString(), returned: [commentId] } } });
      await settle(f);
      await release(f, holdId);
      await settle(f, 3);
      await expectNeverAnswered(f, commentId);
    }, 60_000);
  }

  it("a comment accepted just before the pause on a task that never ran: saved, held, answered once after the release", async () => {
    const f = await seedTask();
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "Accepted just before the pause.", createdAt: new Date(Date.now() - 1_000) });
    const holdId = await pause(f);
    await wakeForComment(f, commentId, "alice");
    expect((await personWake(f, commentId)).status).toBe("deferred_issue_execution");
    await expectHeldDuringPause(f, commentId);
    await release(f, holdId);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);

  it("a batch two people wrote before the pause is held whole and answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const first = await waitingMessage(f, "alice");
    const second = randomUUID();
    const at = new Date(Date.now() - 30_000);
    await db.insert(issueComments).values({ id: second, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "bob", body: "And from bob.", createdAt: at, updatedAt: at });
    // Coalesced into alice's receipt: the batch now names bob's comment last.
    const wake = await personWake(f, first);
    await db.update(agentWakeupRequests).set({ payload: { ...wake.payload!, commentId: second, _paperclipWakeContext: {
      ...(wake.payload!._paperclipWakeContext as Record<string, unknown>), commentId: second, wakeCommentId: second,
      wakeCommentIds: [first, second] } } }).where(eq(agentWakeupRequests.id, wake.id));
    const holdId = await pause(f);
    await expectHeldDuringPause(f, first);
    expect((await carried(f.companyId, second)).runs).toEqual([]);
    await release(f, holdId);
    await settle(f);
    const run = await expectAnsweredOnceAfterRelease(f, first);
    expect((await expectAnsweredOnceAfterRelease(f, second)).id).toBe(run.id);
  }, 60_000);

  it("a cancel that starts during the pause still cancels a held message", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    await expectHeldDuringPause(f, commentId, 1);
    await cancel(f, f.taskId);
    expect(await personWake(f, commentId)).toMatchObject({ status: "cancelled" });
    await release(f, holdId);
    await settle(f, 3);
    await expectNeverAnswered(f, commentId);
  }, 60_000);

  for (const priorRunFirst of [false, true]) {
    it(`a comment accepted just before the pause whose wake arrives after a cancel inside the paused tree is never saved or answered, even after Restore and Resume (${priorRunFirst ? "after an earlier run" : "task never ran"})`, async () => {
      const f = await seedTask();
      if (priorRunFirst) await priorRun(f);
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
        authorUserId: "alice", body: "Accepted just before the pause.", createdAt: new Date(Date.now() - 1_000) });
      const holdId = await pause(f);
      const cancelId = await cancel(f, f.taskId);
      // The comment's wake reaches admission only now, after the cancel's sweep.
      await wakeForComment(f, commentId, "alice");
      const late = await carried(f.companyId, commentId);
      expect(late.waiting, late.trace).toEqual([]);
      expect(late.runs, late.trace).toEqual([]);
      // Settled as the cancel's sweep settles a waiting message.
      expect(await personWake(f, commentId)).toMatchObject({ status: "cancelled" });
      await settle(f);
      // Restore (the cancel is released), then Resume.
      await release(f, cancelId, { rootId: f.taskId, wakeFailures: true });
      await release(f, holdId, { wakeFailures: true });
      await settle(f, 3);
      await expectNeverAnswered(f, commentId);
      const after = await carried(f.companyId, commentId);
      expect(after.waiting, after.trace).toEqual([]);
    }, 60_000);
  }

  it("a malformed saved comment id never aborts a pause or a cancel", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "alice", payload: { issueId: f.taskId, commentId: "abc12345", _paperclipWakeContext: { issueId: f.taskId,
        taskId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", commentId: "abc12345",
        wakeCommentId: "abc12345", wakeCommentIds: ["abc12345"] } } });
    const holdId = await pause(f);
    await expectKept(f, commentId);
    await cancel(f, f.taskId);
    expect(await personWake(f, commentId)).toMatchObject({ status: "cancelled" });
    await release(f, holdId);
  }, 60_000);

  it("an agent's comment already waiting when the pause starts keeps today's rule: kept, and it runs during the pause", async () => {
    const f = await seedTask();
    await priorRun(f);
    const reviewerId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Reviewer", status: "idle", adapterType: "process" });
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "agent",
      authorAgentId: reviewerId, body: "A note from another agent.", createdAt: at, updatedAt: at });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "agent",
      requestedByActorId: reviewerId, requestedAt: at, idempotencyKey: `issue-comment:${commentId}`,
      payload: { issueId: f.taskId, commentId, _paperclipWakeContext: { issueId: f.taskId, taskId: f.taskId, source: "issue.comment",
        wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    await pause(f);
    await expectKept(f, commentId);
    await settle(f);
    const { runs, trace } = await carried(f.companyId, commentId);
    expect(runs, trace).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.treeHoldInteraction).toBe(true);
  }, 60_000);

  it("an agent's comment deferred during the pause never merges into the held person's wake: it runs as an interaction during the pause; the person's message is answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const reviewerId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Reviewer", status: "idle", adapterType: "process" });
    const personal = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    // The assignee is busy with an earlier interaction run, so the agent's comment is deferred. The deferred-wake
    // merge has no requester filter, but a held wake is no merge target: the agent's comment waits on its own wake.
    const live = await liveRun(f);
    const fromAgent = await sendAgentComment(f, reviewerId);
    const kept = await personWake(f, personal);
    expect(queuedCommentIdsFromWakePayload(kept.payload), JSON.stringify(kept.payload)).toEqual([personal]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, live.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
    await settle(f);
    const agentRuns = (await carried(f.companyId, fromAgent)).runs;
    expect(agentRuns, (await carried(f.companyId, fromAgent)).trace).toHaveLength(1);
    expect(agentRuns[0]!.contextSnapshot?.treeHoldInteraction).toBe(true);
    expect(agentRuns[0]!.contextSnapshot?.wakeCommentIds).not.toContain(personal);
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, agentRuns[0]!.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
    await expectHeldDuringPause(f, personal);
    await release(f, holdId);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, personal);
    expect((await carried(f.companyId, fromAgent)).runs.map(run => run.id)).toEqual([agentRuns[0]!.id]);
  }, 60_000);

  it("an agent's wake that a person's message joined before the pause (agent, person, agent) is held whole: the person's message never runs during the pause; all answered once after the release", async () => {
    const f = await seedTask();
    await priorRun(f);
    const reviewerId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Reviewer", status: "idle", adapterType: "process" });
    // Behind the busy assignee, before the pause: the agent, then alice, then the agent again. The agent's deferred
    // wake stays the outer requester and takes alice's message into its batch.
    const live = await liveRun(f);
    const firstNote = await sendAgentComment(f, reviewerId);
    const personal = await sendComment(f, "alice");
    const secondNote = await sendAgentComment(f, reviewerId);
    const outer = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(personal));
    expect(outer.map(wake => wake.requestedByActorType), JSON.stringify(outer.map(wake => wake.payload))).toContain("agent");
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, live.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.taskId));
    const holdId = await pause(f);
    for (let pass = 0; pass < 3; pass += 1) {
      await settle(f);
      const { runs, waiting, trace } = await carried(f.companyId, personal);
      expect(runs, `pass ${pass + 1} during the pause: ${trace}`).toEqual([]);
      expect(waiting.length, `pass ${pass + 1} during the pause, still owed: ${trace}`).toBeGreaterThan(0);
    }
    await release(f, holdId);
    await settle(f);
    const run = await expectAnsweredOnceAfterRelease(f, personal);
    for (const note of [firstNote, secondNote]) expect((await expectAnsweredOnceAfterRelease(f, note)).id).toBe(run.id);
  }, 90_000);

  it("a native run the pause lets through (an agent's comment) neither seals the held message into its first turn nor steers it in", async () => {
    const f = await seedTask();
    await priorRun(f);
    const personal = await waitingMessage(f, "alice");
    await pause(f);
    // The run an agent's comment started during the pause, running natively and holding the task. Its responsible
    // person is the author of the held message, so first-turn sealing and steering would otherwise take it.
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
      runtimeMode: "native", responsibleUserId: "alice", invocationSource: "on_demand", startedAt: new Date(),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, treeHoldInteraction: true } }).returning();
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, f.taskId));
    const turn = await claimFirstTurnQueuedInput(db, { companyId: f.companyId, runId: run!.id, issueId: f.taskId, agentId: f.agentId });
    expect(turn ?? "").not.toContain("A message from alice");
    const [sealed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect(JSON.stringify(sealed!.contextSnapshot)).not.toContain(personal);
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.taskId));
    expect(await findAutomaticSteeringHead(db, issue!, sealed!, false)).toBeNull();
    expect(await findAutomaticSteeringHead(db, issue!, sealed!, true)).toBeNull();
    await expectKept(f, personal);
  }, 60_000);

  it("a native run the pause lets through never takes a held message parked by a failed start into its opening, nor seals it", async () => {
    const f = await seedTask();
    // A native start for alice's message failed before dispatch; its input was parked for the next start.
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "A message parked by a failed start.", createdAt: at, updatedAt: at });
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed",
      runtimeMode: "native", responsibleUserId: "alice", invocationSource: "on_demand", issueId: f.taskId,
      startedAt: at, finishedAt: at, createdAt: at, contextSnapshot: { issueId: f.taskId, taskId: f.taskId } }).returning();
    const [parked] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "issue",
      triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "alice", requestedAt: at, idempotencyKey: `continuous-unanswered:${failed!.id}`,
      payload: { issueId: f.taskId, preDispatchInputOnly: true, preDispatchSourceRunId: failed!.id, commentId,
        _paperclipWakeContext: { issueId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", forceFreshSession: false,
          wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning();
    await pause(f);
    await expectKept(f, commentId);
    // A native run an agent's comment started during the pause, for the same responsible person, holding the task.
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
      runtimeMode: "native", responsibleUserId: "alice", invocationSource: "on_demand", startedAt: new Date(),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, treeHoldInteraction: true } }).returning();
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, f.taskId));
    const prepared = await prepareConversationTurn(db, run!);
    expect(JSON.stringify(prepared.context)).not.toContain(commentId);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect(JSON.stringify(after!.contextSnapshot)).not.toContain(commentId);
    const turn = await claimFirstTurnQueuedInput(db, { companyId: f.companyId, runId: run!.id, issueId: f.taskId, agentId: f.agentId });
    expect(turn ?? "").not.toContain("parked by a failed start");
    const [sealed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect(JSON.stringify(sealed!.contextSnapshot)).not.toContain(commentId);
    const [kept] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked!.id));
    expect(kept, JSON.stringify(kept)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  }, 60_000);

  it("a parked message a run took into its opening just before the pause is not sealed into its first turn after the pause commits", async () => {
    const f = await seedTask();
    const body = "A message parked by a failed start.";
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body, createdAt: at, updatedAt: at });
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed",
      runtimeMode: "native", responsibleUserId: "alice", invocationSource: "on_demand", issueId: f.taskId,
      startedAt: at, finishedAt: at, createdAt: at, contextSnapshot: { issueId: f.taskId, taskId: f.taskId } }).returning();
    const [parked] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "issue",
      triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "alice", requestedAt: at, idempotencyKey: `continuous-unanswered:${failed!.id}`,
      payload: { issueId: f.taskId, preDispatchInputOnly: true, preDispatchSourceRunId: failed!.id, commentId,
        _paperclipWakeContext: { issueId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", forceFreshSession: false,
          wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning();
    await pause(f);
    // A running native run whose opening took the parked message before the pause committed, and whose first turn
    // is sealed only now (the pause's Stop has not reached it yet).
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
      runtimeMode: "native", responsibleUserId: "alice", invocationSource: "on_demand", startedAt: new Date(),
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, wakeCommentIds: [commentId],
        parkedInputTaken: { runId, commentIds: [commentId], inputAdded: [commentId], marksAdded: [commentId] },
        parkedInputOpening: { runId, commentIds: [commentId],
          bodySha256: { [commentId]: createHash("sha256").update(body, "utf8").digest("hex") } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.taskId));
    await expect(claimFirstTurnQueuedInput(db, { companyId: f.companyId, runId, issueId: f.taskId, agentId: f.agentId }))
      .rejects.toThrow("parked_opening_changed");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run!.contextSnapshot?.firstTurnQueuedInput, JSON.stringify(run!.contextSnapshot)).toBeUndefined();
    const [kept] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked!.id));
    expect(kept, JSON.stringify(kept)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  }, 60_000);

  it("Agent Chat: a message saved while the agent was paused, first delivered after the agent's Resume but before the tree's, is held and answered once", async () => {
    const f = await seedTask();
    await priorRun(f);
    await db.update(issues).set({ conversationAgentId: f.agentId, conversationUserId: "alice", conversationState: "active" } as never)
      .where(eq(issues.id, f.taskId));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    // The chat's durable outbox: the comment row, with no wake yet (the agent was paused).
    const commentId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.taskId, authorType: "user",
      authorUserId: "alice", body: "A chat message from alice.", origin: "comment", clientRequestId: randomUUID(),
      createdAt: at, updatedAt: at } as never);
    const holdId = await pause(f);
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.taskId));
    await deliverConversationComments(db, issue!, (agentId, opts) => heartbeat.wakeup(agentId, opts as never)).catch(() => null);
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${commentId}`));
    expect(saved?.status, JSON.stringify(saved)).toBe("deferred_issue_execution");
    for (let pass = 0; pass < 3; pass += 1) {
      await settle(f);
      const { runs, trace } = await carried(f.companyId, commentId);
      expect(runs, `pass ${pass + 1} during the pause: ${trace}`).toEqual([]);
    }
    await release(f, holdId);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);

  it("Agent Chat: a conversation's waiting message is kept and answered once", async () => {
    const f = await seedTask();
    await priorRun(f);
    await db.update(issues).set({ conversationAgentId: f.agentId, conversationUserId: "alice", conversationState: "active" } as never)
      .where(eq(issues.id, f.taskId));
    const commentId = await waitingMessage(f, "alice");
    await db.update(agentWakeupRequests).set({ idempotencyKey: `conversation-comment:${commentId}` })
      .where(eq(agentWakeupRequests.idempotencyKey, `issue-comment:${commentId}`));
    const holdId = await pause(f);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${commentId}`));
    expect(wake!.status, JSON.stringify([wake!.status, wake!.error])).not.toBe("cancelled");
    for (let pass = 0; pass < 3; pass += 1) {
      await settle(f);
      const { runs, trace } = await carried(f.companyId, commentId);
      expect(runs, `pass ${pass + 1} during the pause: ${trace}`).toEqual([]);
    }
    await release(f, holdId);
    await settle(f);
    await expectAnsweredOnceAfterRelease(f, commentId);
  }, 60_000);
});
