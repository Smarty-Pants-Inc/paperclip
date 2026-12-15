import { agentWakeupRequests, agents, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createReleaseIssueExecution } from "../application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "./postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// A person's chat run A failed its start, persisted a same-run resume and read `failed`; the owner's Retry of it
// was accepted and parked behind that run. The run then resumed and answered the messages it had received.
// Releasing it must not promote the parked Retry into a second run that answers them again, but a run that
// finished WITHOUT publishing an answer to every message it received has answered nothing: the Retry must stay.
describe.skipIf(!support.supported)("a Retry whose source run answered after it was pressed", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("wake-retry-answered-by-source-");
    db = createDb(database.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  type Reply = "first" | "second";
  async function parkedRetry(input: { sourceStatus: "succeeded" | "failed"; retryAt: Date; finishedAt: Date;
    payloadExtra?: Record<string, unknown>; coalescedCount?: number;
    /** One saved agent reply per entry, with the messages its receipt (`continuousReplies`) says it answered. */
    replies?: Reply[][]; conversation?: boolean; received?: Reply[];
    /** Messages the run received by an acknowledged steer after it started, not in its wake. */
    steered?: Reply[];
    /** False: the run saved its final without a `continuousReplies` receipt (a lone final). */
    receipts?: boolean;
    /** The run started after the first message and before the second: the second arrives while it is alive. */
    startedBetween?: boolean;
    /** Only the first message exists in the conversation. */
    onlyFirst?: boolean }) {
    const conversation = input.conversation ?? true;
    const [company] = await db.insert(companies).values({ name: "Retry fixture", issuePrefix: `R${Math.floor(Math.random() * 1e6)}`,
      defaultResponsibleUserId: "owner" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Retry agent", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Retry chat", status: "in_progress",
      priority: "medium", assigneeAgentId: agent.id,
      ...(conversation ? { conversationAgentId: agent.id, conversationUserId: "owner", conversationState: "active" as const } : {}),
    }).returning();
    const asked = new Date(input.retryAt.getTime() - 60_000);
    const [first, second] = await db.insert(issueComments).values((["first", "second"] as const).slice(0, input.onlyFirst ? 1 : 2).map((which, i) => ({
      companyId: company.id, issueId: issue.id, authorUserId: "owner", authorType: "user" as const,
      body: `${which} message`, createdAt: new Date(asked.getTime() + i * 1_000) }))).returning();
    const byName = { first, second };
    const steered = input.steered ?? [];
    const received = (input.received ?? ["first", "second"]).filter(which => !steered.includes(which)).map(which => byName[which].id);
    const [source] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id,
      invocationSource: "on_demand", status: input.sourceStatus, finishedAt: input.finishedAt,
      ...(input.startedBetween ? { startedAt: new Date(asked.getTime() + 500) } : {}),
      contextSnapshot: { issueId: issue.id, wakeCommentIds: received } }).returning();
    await db.update(issues).set({ executionRunId: source.id }).where(eq(issues.id, issue.id));
    const receipts: Record<string, unknown> = {};
    for (const [i, answers] of (input.replies ?? []).entries()) {
      const [reply] = await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorAgentId: agent.id,
        authorType: "agent", createdByRunId: source.id, body: `answer to the ${answers.join(" and ")} message`,
        createdAt: new Date(input.retryAt.getTime() + 10_000 + i * 1_000) }).returning();
      receipts[`reply-${i}`] = { commentId: reply.id, questionCommentIds: answers.map(which => byName[which].id) };
    }
    const acknowledged = Object.fromEntries(steered.map(which => [byName[which].id, { status: "acknowledged" }]));
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: acknowledged,
      ...(input.replies?.length && input.receipts !== false ? { continuousReplies: receipts } : {}) } })
      .where(eq(heartbeatRuns.id, source.id));
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId: company.id, agentId: agent.id, source: "on_demand", triggerDetail: "manual", reason: "task_retry",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "owner",
      requestedAt: input.retryAt, idempotencyKey: `task-retry:${source.id}`, coalescedCount: input.coalescedCount ?? 0,
      payload: { issueId: issue.id, taskRetry: { schema: "paperclip.task-retry.v1", strategy: "evaluate",
        sourceRunId: source.id, actorId: "owner", actorSource: "session" }, ...input.payloadExtra },
    }).returning();
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => "owner",
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    });
    const result = await release({ companyId: company.id, runId: source.id, now: new Date(), suppressImmediateRecovery: true });
    const [after] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
    const started = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake.id));
    return { result, after, started, source };
  }

  const pressed = () => new Date(Date.now() - 120_000);
  const finishedAfter = (at: Date) => new Date(at.getTime() + 105_000);
  const kept = (r: Awaited<ReturnType<typeof parkedRetry>>) => {
    expect(r.after.status).not.toBe("coalesced");
    expect(r.after.runId).not.toBe(r.source.id);
  };

  it("folds the Retry into its source run when every message that run received has a saved reply", async () => {
    const at = pressed();
    const { result, after, started, source } = await parkedRetry({ sourceStatus: "succeeded", retryAt: at,
      finishedAt: finishedAfter(at), replies: [["first"], ["second"]] });
    expect(started).toEqual([]);
    expect(result.outcome.kind).not.toBe("promoted");
    expect(after).toMatchObject({ status: "coalesced", runId: source.id });
  });

  // The live shape of a resumed run that takes the newer message by an acknowledged steer: it saves ONE final, after
  // both messages, and records no receipt. That reply follows both messages but is not bound to the first.
  // A message queued while the run is alive can reach it with no receipt: the run reads it through task history and
  // cites it in its result. Its single final answers that message; the first message, which only the Retry would
  // answer, has no reply bound to it.
  // A message saved BEFORE the run was created (queued behind an earlier turn) is neither in the run's receipts nor
  // saved while it was alive, yet the resumed run can read it through task history and answer it. That one final is
  // bound to the newer message only: the first message, which only the Retry would answer, has no reply.
  it("keeps the Retry when a message saved before the run was created was read and its one final answers only it", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      received: ["first"], replies: [["second"]], receipts: false });
    kept(r);
    expect(r.result.outcome.kind).toBe("promoted");
    expect(r.started).toHaveLength(1);
  });

  it("keeps the Retry when a message saved before the run was created is still owed an answer", async () => {
    const at = pressed();
    kept(await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      received: ["first"], replies: [["first"]] }));
  });

  it("keeps the Retry when a message queued during the run was read and cited and one final answers only it", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      received: ["first"], startedBetween: true, replies: [["second"]], receipts: false });
    kept(r);
    expect(r.result.outcome.kind).toBe("promoted");
    expect(r.started).toHaveLength(1);
  });

  it("keeps the Retry when a message queued during the run has no reply bound to it, although the first has", async () => {
    const at = pressed();
    kept(await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      received: ["first"], startedBetween: true, replies: [["first"]] }));
  });

  it("folds the Retry when a message queued during the run and the first each have their own bound reply", async () => {
    const at = pressed();
    const { after, started, source } = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      received: ["first"], startedBetween: true, replies: [["first"], ["second"]] });
    expect(started).toEqual([]);
    expect(after).toMatchObject({ status: "coalesced", runId: source.id });
  });

  it("keeps the Retry when a lone final follows two messages and no receipt binds it to the first", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      steered: ["second"], replies: [["second"]], receipts: false });
    kept(r);
    expect(r.result.outcome.kind).toBe("promoted");
    expect(r.started).toHaveLength(1);
  });

  it("keeps the Retry when one reply is the only binding for both messages", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      steered: ["second"], replies: [["first", "second"]] });
    kept(r);
  });

  it("folds the Retry when the source run received one message and a saved reply answers it", async () => {
    const at = pressed();
    const { after, started, source } = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      received: ["first"], onlyFirst: true, replies: [["first"]], receipts: false });
    expect(started).toEqual([]);
    expect(after).toMatchObject({ status: "coalesced", runId: source.id });
  });

  it("folds the Retry when each of two messages, one steered, has its own bound reply", async () => {
    const at = pressed();
    const { after, started, source } = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      steered: ["second"], replies: [["first"], ["second"]] });
    expect(started).toEqual([]);
    expect(after).toMatchObject({ status: "coalesced", runId: source.id });
  });

  it("keeps the Retry when the source run succeeded without publishing any answer", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at), replies: [] });
    kept(r);
    expect(r.result.outcome.kind).toBe("promoted");
    expect(r.started).toHaveLength(1);
  });

  it("keeps the Retry when only one of the two messages the source run received was answered", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at), replies: [["second"]] });
    kept(r);
    expect(r.result.outcome.kind).toBe("promoted");
    expect(r.started).toHaveLength(1);
  });

  it("keeps the Retry when the source run received no message of the conversation", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at), received: [],
      replies: [["first"], ["second"]] });
    kept(r);
  });

  it("keeps the Retry of a task that is not a conversation", async () => {
    const at = pressed();
    const r = await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at), conversation: false,
      replies: [["first"], ["second"]] });
    kept(r);
  });

  // A parked Retry can also carry other input (a merged message, an approval, a
  // coalesced signal). The run that answered never read it, so it must not fold,
  // whatever the replies to the messages the source run received.
  it.each([
    ["a merged message", { payloadExtra: { queuedCommentIds: ["00000000-0000-4000-8000-000000000001"] } }],
    ["a merged wake context", { payloadExtra: { _paperclipWakeContext: { wakeReason: "approval_approved",
      wakeCommentIds: ["00000000-0000-4000-8000-000000000002"] } } }],
    ["an approval", { payloadExtra: { approvalId: "00000000-0000-4000-8000-000000000003" } }],
    ["a coalesced signal", { coalescedCount: 1 }],
  ])("never folds a parked Retry that also carries %s", async (_label, extra) => {
    const at = pressed();
    kept(await parkedRetry({ sourceStatus: "succeeded", retryAt: at, finishedAt: finishedAfter(at),
      replies: [["first"], ["second"]], ...extra }));
  });

  it("still starts a Retry pressed on a run that had already finished", async () => {
    const finished = new Date(Date.now() - 120_000);
    const { result, started } = await parkedRetry({ sourceStatus: "succeeded", retryAt: new Date(finished.getTime() + 5_000),
      finishedAt: finished, replies: [["first"], ["second"]] });
    expect(result.outcome.kind).toBe("promoted");
    expect(started).toHaveLength(1);
  });

  it("never folds a Retry into a source run that stayed failed", async () => {
    const at = pressed();
    kept(await parkedRetry({ sourceStatus: "failed", retryAt: at, finishedAt: finishedAfter(at), replies: [["first"], ["second"]] }));
  });
});
