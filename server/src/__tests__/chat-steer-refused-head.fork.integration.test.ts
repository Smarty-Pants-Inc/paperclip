import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { steerCommittedQueuedComment } from "../modules/wake-queue/index.js";
import { findAutomaticSteeringHead, readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The automatic steering drain works one message at a time, oldest first. A message the live turn cannot take (an earlier dispatch of it left its reservation, so a second send is refused;
// the turn is not attached) must stay queued for its own turn WITHOUT stopping the drain: the next message, saved while the same turn is live, still has to be tried. Both ways cross-process
// work runs: the split controller (the primary deployment) and the single process. With no live provider session in a database, an attempt that reaches the send ends in
// steering_temporarily_unavailable ("not attached"), which is how the tests see that a message WAS tried.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the steering drain and a message the live turn cannot take", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-steer-refused-head-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A chat run live in its turn; two messages saved while it works, both in the ONE deferred wake the product merges them into; the FIRST has an earlier dispatch's reservation on it. */
  async function seed(input: { separateWakes?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const runCreatedAt = new Date(Date.now() - 300_000);
    const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), first = randomUUID(), second = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-200) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: [alphaId] } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    for (const [id, body, ms] of [[first, "FIRST", 30_000], [second, "SECOND", 40_000]] as const) {
      await db.insert(issueComments).values({ id, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body, createdAt: at(ms), updatedAt: at(ms) });
    }
    const wake = async (ids: string[], requestedMs: number, extra: Record<string, unknown> = {}) => {
      const id = randomUUID();
      await db.insert(agentWakeupRequests).values({ id, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(requestedMs),
        idempotencyKey: `conversation-comment:${ids[0]}`,
        payload: { issueId: issue!.id, commentId: ids[0], _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: ids[0], wakeCommentId: ids[0], wakeCommentIds: ids }, ...extra } });
      return id;
    };
    // An earlier dispatch of FIRST reserved it and never settled (a crash between the reservation and the send): a second send of it is refused for as long as the reservation stands.
    const reservation = (queueId: string) => ({ queuedSteeringReservations: { [first]: { queueId, targetRunId: runId, expectedTurnId: "turn-1", messageDigest: "x", commentUpdatedAt: at(30_000).toISOString() } } });
    const wakeId = randomUUID();
    if (input.separateWakes) {
      const firstWake = randomUUID();
      await db.insert(agentWakeupRequests).values({ id: firstWake, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30_000), idempotencyKey: `conversation-comment:${first}`,
        payload: { issueId: issue!.id, commentId: first, ...reservation(firstWake), _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: first, wakeCommentId: first, wakeCommentIds: [first] } } });
      await wake([second], 40_000);
    } else {
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30_000), idempotencyKey: `conversation-comment:${first}`,
        payload: { issueId: issue!.id, commentId: first, ...reservation(wakeId), _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: first, wakeCommentId: first, wakeCommentIds: [first, second] } } });
    }
    return { scope: { companyId, issueId: issue!.id, agentId }, first, second, runId };
  }

  /** One drain pass, as reconsiderQueuedCommentSteering runs it: until nothing is left to try. */
  async function pass(scope: { companyId: string; issueId: string; agentId: string }) {
    const refused = new Set<string>();
    const outcomes: string[] = [];
    for (let attempt = 0; attempt < 5; attempt++) {
      const outcome = await steerCommittedQueuedComment(db, { ...scope, refused }).then(
        value => value === undefined ? "none" : value === "refused" ? "refused" : "sent",
        (error: { code?: string }) => `threw:${error.code ?? String(error)}`);
      outcomes.push(outcome);
      if (outcome === "none" || outcome.startsWith("threw")) break;
    }
    return { outcomes, refused };
  }

  describe.each([["cross-process work ON", "true"], ["cross-process work OFF", "false"]])("%s", (_name, flag) => {
    const withFlag = async (run: () => Promise<void>) => {
      const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      process.env.PAPERCLIP_CROSS_PROCESS_WORK = flag;
      try { await run(); } finally { if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before; }
    };

    it.each([["one merged wake", false], ["two wakes", true]])("the head is the next message once the refused one is skipped (%s)", async (_shape, separateWakes) => {
      await withFlag(async () => {
        const f = await seed({ separateWakes });
        const [issue] = await db.select().from(issues).where(eq(issues.id, f.scope.issueId));
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
        const head = (skip?: ReadonlySet<string>) => findAutomaticSteeringHead(db, issue!, run! as never, flag === "false", "automatic", undefined, skip).then(value => value?.commentId ?? null);
        expect(await head()).toBe(f.first);
        expect(await head(new Set([f.first]))).toBe(f.second);
        expect(await head(new Set([f.first, f.second]))).toBeNull();
      });
    }, 60_000);

    // A live provider session is needed to reach the send without cross-process work (the single process owns it), so the drain itself is exercised on the split controller only.
    it.skipIf(flag === "false").each([["one merged wake", false], ["two wakes", true]])("the drain: a message whose earlier dispatch is unsettled stays queued, and the next message is still tried (%s)", async (_shape, separateWakes) => {
      await withFlag(async () => {
        const f = await seed({ separateWakes });
        const { outcomes, refused } = await pass(f.scope);
        expect(outcomes[0], "the first message is refused, not thrown past the drain").toBe("refused");
        expect(refused.has(f.first)).toBe(true);
        expect(refused.has(f.second), "the second message, saved while the same turn is live, was tried").toBe(true);
        expect(outcomes.at(-1)).toBe("none");
      });
    }, 60_000);
  });

  // The person's queue, read while a run that waits behind the live turn exists (an automation or card-answer run, saved with a message of its own): the queue is the message saved behind the LIVE turn,
  // which can be steered into it; the waiting run's own opening does not take its place.
  it("lists the message saved behind the live turn, not the opening of a run that waits behind it", async () => {
    const f = await seed({ separateWakes: true });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.scope.issueId));
    const [live] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const waitingRunId = randomUUID(), waitingWakeId = randomUUID(), waitingMessage = randomUUID();
    const { companyId, agentId } = f.scope;
    await db.insert(issueComments).values({ id: waitingMessage, companyId, issueId: f.scope.issueId, authorType: "user", authorUserId: "local-board", body: "OPENING OF THE WAITING RUN", createdAt: new Date(Date.now() - 400_000) });
    await db.insert(agentWakeupRequests).values({ id: waitingWakeId, companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented", status: "queued", runId: waitingRunId,
      requestedByActorType: "user", requestedByActorId: "local-board", requestedAt: new Date(Date.now() - 350_000),
      payload: { issueId: f.scope.issueId, commentId: waitingMessage, _paperclipWakeContext: { issueId: f.scope.issueId, wakeCommentId: waitingMessage, wakeCommentIds: [waitingMessage] } } });
    await db.insert(heartbeatRuns).values({ id: waitingRunId, companyId, agentId, status: "queued", runtimeMode: "native", invocationSource: "automation", wakeupRequestId: waitingWakeId,
      contextSnapshot: { issueId: f.scope.issueId, taskId: f.scope.issueId, wakeCommentId: waitingMessage, wakeCommentIds: [waitingMessage] } });
    const queue = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: live! as never, actor: { actorType: "user", actorId: "local-board" } as never });
    expect(queue.state).toBe("deferred");
    expect(queue.targetRunId).toBe(f.runId);
    expect(queue.entries.map(entry => entry.comment.id)).not.toContain(waitingMessage);
    expect(queue.entries.map(entry => entry.comment.id)).toContain(f.first);
  }, 60_000);
});
