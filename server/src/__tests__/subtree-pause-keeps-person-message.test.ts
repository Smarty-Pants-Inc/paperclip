import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { deliverPendingPauseResumes, resumePauseInterruptedWork } from "../services/issue-tree-resume.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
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
    await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.taskId, commentId }, requestedByActorType: "user", requestedByActorId: author,
      idempotencyKey: `issue-comment:${commentId}`,
      contextSnapshot: { issueId: f.taskId, taskId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", commentId,
        wakeCommentId: commentId, wakeCommentIds: [commentId] } }).catch(() => null);
    return commentId;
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
    const waiting = wakes.filter(wake => !wake.runId && !["cancelled", "skipped", "failed", "completed"].includes(wake.status));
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
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.idempotencyKey, `issue-comment:${commentId}`)));
    return wake!;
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
      // Sent while the run holds the task: admission defers it behind that run.
      const commentId = await sendComment(f, "alice");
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

  it("an agent Pause with a subtree pause keeps it: answered once after both lift", async () => {
    const f = await seedTask();
    await priorRun(f);
    const commentId = await waitingMessage(f, "alice");
    const holdId = await pause(f);
    await db.update(agents).set({ status: "paused", lifecycleState: "pausing", lifecycleHolds: ["manual"],
      lifecycleOperation: { pauseCause: { holds: ["manual"] } } as never }).where(eq(agents.id, f.agentId));
    await heartbeat.agentInvocationStopBlocker([f.agentId], "Agent lifecycle stop requested", { preservePauseDeferred: true });
    await expectKept(f, commentId);
    await release(f, holdId, { wakeFailures: true });
    await settle(f);
    await expectNeverAnswered(f, commentId);
    await db.update(agents).set({ status: "idle", lifecycleState: "ready", lifecycleHolds: [], lifecycleOperation: null })
      .where(eq(agents.id, f.agentId));
    await settle(f);
    await expectAnsweredOnce(f, commentId, "alice");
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
