import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { resumePauseInterruptedWork } from "../services/issue-tree-resume.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's message waits for its task's agent as a saved wake (no run yet). An operator pauses the
// subtree and later releases it. Creating the pause cancels every unclaimed wake in the subtree, the
// person's included (issue-tree-control.ts cancelUnclaimedWakeupsForTree), and the release pass looks
// only at runs the pause interrupted (findOwedPauseResume): nothing carries the message again.
// The tests drive the same service calls, in the same order and with the same operator actor, as the
// hold routes (routes/issue-tree-control.ts: createHold, then cancelUnclaimedWakeupsForTree; releaseHold,
// then the resume pass), then worker passes 30 s apart, on a real database with the production wake
// admission. Process run admission is closed, so an admitted run stays queued and is read from its row.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a person's saved message across a subtree pause", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    closeProcessRunAdmission();
    temporary = await startEmbeddedPostgresTestDatabase("subtree-pause-carry-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  const operator = { actorType: "user" as const, actorId: "board-user", userId: "board-user" };
  /** The resume actor the release route passes: the operator's own. */
  const routeActor = { actorType: "user" as const, actorId: "board-user", agentId: null, runId: null, agentApiKeyId: null };

  type Fixture = { companyId: string; agentId: string; rootId: string; taskId: string; commentId: string; wakeId: string };

  /** A task under a root, assigned to `agentId`, with a person's verified waiting wake for that agent. */
  async function seed(): Promise<Fixture> {
    const companyId = randomUUID(), agentId = randomUUID(), rootId = randomUUID(), taskId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: rootId, companyId, title: "Root", status: "todo", priority: "medium" });
    await db.insert(issues).values({ id: taskId, companyId, parentId: rootId, title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId });
    return { companyId, agentId, rootId, taskId, ...await personWake(companyId, agentId, taskId) };
  }

  async function personWake(companyId: string, agentId: string, taskId: string) {
    const commentId = randomUUID(), requestedAt = new Date(Date.now() - 60_000);
    await db.insert(issueComments).values({ id: commentId, companyId, issueId: taskId, authorType: "user",
      authorUserId: "board-user", body: "Please also check the second file.", createdAt: requestedAt, updatedAt: requestedAt });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "board-user", requestedAt, idempotencyKey: `issue-comment:${commentId}`,
      payload: { issueId: taskId, commentId, _paperclipWakeContext: { issueId: taskId, taskId, source: "issue.comment",
        wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning();
    return { commentId, wakeId: wake!.id };
  }

  /** The hold routes' calls, then worker passes. The cancel call passes the option a keep-in-sweep route passes;
   * a service without it ignores it, exactly as its route does not pass it. */
  async function pauseAndRelease(f: Fixture, between?: () => Promise<void>) {
    const tree = issueTreeControlService(db);
    const created = await tree.createHold(f.companyId, f.rootId, { mode: "pause", reason: "operator pause", actor: operator });
    await (tree.cancelUnclaimedWakeupsForTree as (...args: unknown[]) => Promise<unknown>)(f.companyId, f.rootId,
      "Cancelled because an active subtree pause hold was created", { keepInteractionWakes: true, carryForPauseHoldId: created.hold.id });
    await between?.();
    const released = await tree.releaseHold(f.companyId, f.rootId, created.hold.id, { reason: "operator resumed", actor: operator });
    await resumePass(f, released.id);
    for (let pass = 0; pass < 3; pass += 1) await workerPass(f);
    return released;
  }

  async function resumePass(f: Fixture, holdId?: string) {
    const tree = issueTreeControlService(db);
    const hold = holdId ? await tree.getHold(f.companyId, holdId) : null;
    const currentTree = await tree.listTreeIssues(f.companyId, f.rootId);
    await resumePauseInterruptedWork(db, { companyId: f.companyId,
      issueIds: [...(hold?.members ?? []).map(member => member.issueId), ...currentTree.map(issue => issue.id)],
      ...(hold ? { suppressedByHoldId: hold.id } : {}), rootIssueId: f.rootId, actor: routeActor,
      wakeup: (agentId, opts) => heartbeat.wakeup(agentId, opts) });
  }

  /** Worker passes 30 s apart: every saved receipt of the company is due again. */
  async function workerPass(f: Fixture) {
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
  }

  /** Runs (queued while admission is closed, or later) that carry the person's comment. */
  async function runsCarrying(f: Fixture) {
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .filter(run => run.status !== "cancelled"
        && ((run.contextSnapshot as { wakeCommentIds?: unknown } | null)?.wakeCommentIds as unknown[] | undefined ?? []).includes(f.commentId));
  }
  /** Saved receipts for the comment still waiting on a condition. */
  async function waitingReceipts(f: Fixture) {
    return (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(f.commentId)
        || (wake.payload as { commentId?: string } | null)?.commentId === f.commentId);
  }
  async function report(label: string, f: Fixture) {
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    console.info(label, JSON.stringify({
      wakes: wakes.map(wake => ({ id: wake.id.slice(0, 8), agent: wake.agentId.slice(0, 8), status: wake.status, reason: wake.reason,
        actor: wake.requestedByActorType, runId: wake.runId?.slice(0, 8) ?? null, error: wake.error,
        wait: (wake.payload as { executionWait?: { reason?: string } } | null)?.executionWait?.reason ?? null,
        comments: queuedCommentIdsFromWakePayload(wake.payload).includes(f.commentId) })),
      runs: (await runsCarrying(f)).map(run => ({ id: run.id.slice(0, 8), status: run.status, wakeupRequestId: run.wakeupRequestId?.slice(0, 8) })),
    }));
  }
  /** The person needs one run that carries their message, started by a system resume (a person's own wake would
   * meet the stopped run's source checks again), and nothing left waiting for it. */
  async function expectCarriedOnce(f: Fixture) {
    const runs = await runsCarrying(f);
    expect(runs).toHaveLength(1);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, runs[0]!.wakeupRequestId ?? ""));
    expect(wake).toMatchObject({ requestedByActorType: "system", reason: "issue_tree_resumed" });
    expect(await waitingReceipts(f)).toEqual([]);
  }

  it("gives the person's message one run after the pause is released", async () => {
    const f = await seed();
    await pauseAndRelease(f);
    await report("stock shape after release:", f);
    await expectCarriedOnce(f);
    // Another resume pass and more worker passes add none.
    await resumePass(f);
    await workerPass(f);
    expect(await runsCarrying(f)).toHaveLength(1);
  }, 60_000);

  // Guards: a message the agent already received is not carried again.
  it("does not carry a message that a finished run already delivered", async () => {
    const f = await seed();
    await pauseAndRelease(f, async () => {
      const finished = new Date();
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
        runtimeMode: "legacy", invocationSource: "on_demand", startedAt: finished, finishedAt: finished,
        contextSnapshot: { issueId: f.taskId, taskId: f.taskId, wakeCommentId: f.commentId, wakeCommentIds: [f.commentId] } });
    });
    await report("delivered by a finished run:", f);
    expect((await runsCarrying(f)).filter(run => run.status !== "succeeded")).toEqual([]);
    expect(await waitingReceipts(f)).toEqual([]);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.reason, "issue_tree_resumed")))).filter(wake =>
      queuedCommentIdsFromWakePayload(wake.payload).includes(f.commentId))).toEqual([]);
  }, 60_000);

  it("does not carry a message that a live turn acknowledged as steered", async () => {
    const f = await seed();
    await pauseAndRelease(f, async () => {
      const started = new Date();
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
        runtimeMode: "native", invocationSource: "on_demand", nativeIssueId: f.taskId, startedAt: started,
        contextSnapshot: { issueId: f.taskId, taskId: f.taskId },
        resultJson: { queuedSteeringAcknowledgements: { [f.commentId]: { status: "acknowledged", queueId: f.wakeId,
          turnId: "steered-turn", acknowledgedAt: started.toISOString() } } } });
    });
    await report("delivered by a steer:", f);
    // No run and no resume wake carries it again (the live turn's own release settles any receipt behind it).
    expect(await runsCarrying(f)).toEqual([]);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.reason, "issue_tree_resumed")))).filter(wake =>
      queuedCommentIdsFromWakePayload(wake.payload).includes(f.commentId))).toEqual([]);
  }, 60_000);
});
