import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";

// The provider boundary only: no database holds a live provider session, so a steer is observed where it is SENT, and the provider acknowledges it. Everything else (the queue, the wake, the run's
// receipts, the drain) is the real code on a real database, with cross-process work ON (the split controller, the primary deployment).
const sent = vi.hoisted(() => [] as string[]);
const hooks = vi.hoisted(() => ({ afterSend: null as null | (() => Promise<void>) }));
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  return { ...actual, steerNativeSession: vi.fn(async (input: { message: string }) => { sent.push(input.message); await hooks.afterSend?.(); return { turnId: "turn-1" }; }) };
});
process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
const { steerCommittedQueuedComment } = await import("../modules/wake-queue/index.js");
const { currentControllerBootId } = await import("../services/controller-process-identity.js");
const { releaseUncoveredSteeredWakes } = await import("../services/steered-wake-release.js");
const { queuedCommentIdsFromWakePayload } = await import("../lib/queued-comment-context.js");
const { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } = await import("./helpers/embedded-postgres.js");

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("what the steering drain delivers into a live turn", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-steer-delivered-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });
  beforeEach(() => { sent.length = 0; hooks.afterSend = null; });

  /** A chat run live in its turn; two messages saved while it works, both in the ONE deferred wake the product merges them into; the FIRST has an earlier dispatch's reservation on it. */
  async function seedMessages(input: { separateWakes?: boolean; preCreationFirst?: boolean; reserveFirst?: boolean } = {}) {
    const firstMs = input.preCreationFirst ? -10_000 : 30_000;
    const reserveFirst = input.reserveFirst ?? true;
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
    for (const [id, body, ms] of [[first, "FIRST", firstMs], [second, "SECOND", 40_000]] as const) {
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
    const reservation = (queueId: string) => !reserveFirst ? {} : ({ queuedSteeringReservations: { [first]: { queueId, targetRunId: runId, expectedTurnId: "turn-1", messageDigest: "x", commentUpdatedAt: at(firstMs).toISOString() } } });
    const wakeId = randomUUID();
    if (input.separateWakes) {
      const firstWake = randomUUID();
      await db.insert(agentWakeupRequests).values({ id: firstWake, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(firstMs), idempotencyKey: `conversation-comment:${first}`,
        payload: { issueId: issue!.id, commentId: first, ...reservation(firstWake), _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: first, wakeCommentId: first, wakeCommentIds: [first] } } });
      await wake([second], 40_000);
    } else {
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(firstMs), idempotencyKey: `conversation-comment:${first}`,
        payload: { issueId: issue!.id, commentId: first, ...reservation(wakeId), _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: first, wakeCommentId: first, wakeCommentIds: [first, second] } } });
    }
    return { scope: { companyId, issueId: issue!.id, agentId }, first, second, runId };
  }


  const drain = async (scope: { companyId: string; issueId: string; agentId: string }, afterOutcome?: () => Promise<void>) => {
    const refused = new Set<string>();
    const outcomes: string[] = [];
    for (let attempt = 0; attempt < 6; attempt++) {
      const outcome = await steerCommittedQueuedComment(db, { ...scope, refused }).then(
        value => value === undefined ? "none" : value === "refused" ? "refused" : "sent", (error: { code?: string }) => `threw:${error.code ?? String(error)}`);
      outcomes.push(outcome);
      await afterOutcome?.();
      if (outcome === "none" || outcome.startsWith("threw")) break;
    }
    return outcomes;
  };
  const wakeRow = (id: string) => db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)).then(rows => rows[0]!);
  const acknowledged = async (runId: string, id: string) => {
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return (run!.resultJson as { queuedSteeringAcknowledgements?: Record<string, { status?: string }> } | null)?.queuedSteeringAcknowledgements?.[id]?.status;
  };

  it.each([["one merged wake", false], ["two wakes", true]])("a message behind one the turn cannot take is still sent into it (%s)", async (_shape, separateWakes) => {
    const f = await seedMessages({ separateWakes });
    const outcomes = await drain(f.scope);
    expect(outcomes[0]).toBe("refused");
    expect(outcomes).toContain("sent");
    expect(sent).toHaveLength(1);
    expect(sent[0]).toContain("SECOND");
    expect(sent[0]).not.toContain("FIRST");
    expect(await acknowledged(f.runId, f.second)).toBe("acknowledged");
    expect(await acknowledged(f.runId, f.first)).toBeUndefined();
  }, 60_000);

  it.each([["one merged wake", false], ["two wakes", true]])("a message saved during the live turn is steered even when an earlier one, saved before the turn existed, waits for its own turn (%s)", async (_shape, separateWakes) => {
    const f = await seedMessages({ separateWakes, preCreationFirst: true, reserveFirst: false });
    const outcomes = await drain(f.scope);
    expect(outcomes).toEqual(["sent", "none"]);
    expect(sent).toHaveLength(1);
    expect(sent[0]).toContain("SECOND");
    expect(sent[0]).not.toContain("FIRST");
    expect(await acknowledged(f.runId, f.second)).toBe("acknowledged");
    // The earlier message is not lost: it is still queued, for its own turn.
    expect(await acknowledged(f.runId, f.first)).toBeUndefined();
    const [left] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId)).orderBy(agentWakeupRequests.requestedAt);
    expect(left!.status).toBe("deferred_issue_execution");
  }, 60_000);

  // A failure AFTER the provider took the message ends the pass: the message may have been delivered, and the drain must not go on to steer more into a turn whose state it no longer knows.
  it("a failure after the message was sent ends the pass (nothing more is sent behind it)", async () => {
    const f = await seedMessages({ separateWakes: true, reserveFirst: false, preCreationFirst: false });
    // The provider takes the first message; the run ends before its receipt is written.
    hooks.afterSend = async () => { await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, f.runId)); hooks.afterSend = null; };
    const outcomes = await drain(f.scope, async () => { await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.runId)); });
    expect(outcomes).toEqual(["threw:queued_comment_stale_target"]);
    expect(sent).toHaveLength(1);
    expect(sent[0]).toContain("FIRST");
  }, 60_000);

  // The message steered out of a merged wake leaves its older neighbour in it. If the turn is cut before a reply, the steered message goes back into that wake, in order, for the next run.
  it("a merged wake's steered message goes back into the wake when the turn is cut before a reply", async () => {
    const f = await seedMessages({ preCreationFirst: true, reserveFirst: false });
    expect(await drain(f.scope)).toEqual(["sent", "none"]);
    const wakeIds = async () => {
      const [wake] = await db.select({ payload: agentWakeupRequests.payload, status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId));
      return { ids: queuedCommentIdsFromWakePayload(wake!.payload), status: wake!.status };
    };
    expect(await wakeIds()).toEqual({ ids: [f.first], status: "deferred_issue_execution" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([f.second]);
    expect(await wakeIds()).toEqual({ ids: [f.first, f.second], status: "deferred_issue_execution" });
    // Once only.
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([]);
  }, 60_000);
});
