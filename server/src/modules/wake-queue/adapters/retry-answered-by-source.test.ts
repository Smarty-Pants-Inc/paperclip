import { agentWakeupRequests, agents, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createReleaseIssueExecution } from "../application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "./postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// A person's chat run A failed its start, persisted a same-run resume and read `failed`; the owner's Retry of it was
// accepted and parked behind that run. The run then resumed and finished. Releasing it may start the Retry as a run
// of its own, and that run can answer a message a second time: a duplicate is the person's choice, because the person
// pressed Retry. What must never happen is that the Retry is dropped while a message is still unanswered. Deciding that a
// finished run "answered" is not safe: one saved reply can follow several messages, a run can read a message it was
// never handed, and a message can sit further back than any bounded look. So a parked Retry always starts.
describe.skipIf(!support.supported)("a parked Retry whose source run finished after it was pressed", () => {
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

  type Fixture = Awaited<ReturnType<typeof fixture>>;
  async function fixture() {
    const [company] = await db.insert(companies).values({ name: "Retry fixture", issuePrefix: `R${Math.floor(Math.random() * 1e6)}`,
      defaultResponsibleUserId: "owner" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Retry agent", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Retry chat", status: "in_progress",
      priority: "medium", assigneeAgentId: agent.id, conversationAgentId: agent.id, conversationUserId: "owner",
      conversationState: "active" as const }).returning();
    const at = Date.now() - 3_600_000;
    let tick = 0;
    return {
      company, agent, issue,
      next: () => new Date(at + 1_000 * ++tick),
      async person(body: string, createdAt: Date) {
        const [row] = await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorUserId: "owner",
          authorType: "user" as const, body, createdAt }).returning();
        return row;
      },
      async run(status: "succeeded" | "failed", values: { finishedAt: Date; wake?: string[]; steered?: string[]; receipts?: Record<string, unknown> }) {
        const [row] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, invocationSource: "on_demand",
          status, finishedAt: values.finishedAt, contextSnapshot: { issueId: issue.id, wakeCommentIds: values.wake ?? [] },
          resultJson: { queuedSteeringAcknowledgements: Object.fromEntries((values.steered ?? []).map(id => [id, { status: "acknowledged" }])),
            ...(values.receipts ? { continuousReplies: values.receipts } : {}) } }).returning();
        return row;
      },
      async reply(runId: string, body: string, createdAt: Date) {
        const [row] = await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorAgentId: agent.id,
          authorType: "agent", createdByRunId: runId, body, createdAt }).returning();
        return row;
      },
    };
  }

  /** Parks the owner's Retry of `source` (bare, pressed at `retryAt`) and releases the source run. */
  async function release(f: Fixture, source: { id: string }, retryAt: Date, payloadExtra: Record<string, unknown> = {}, coalescedCount = 0) {
    await db.update(issues).set({ executionRunId: source.id }).where(eq(issues.id, f.issue.id));
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId: f.company.id, agentId: f.agent.id, source: "on_demand", triggerDetail: "manual", reason: "task_retry",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "owner",
      requestedAt: retryAt, idempotencyKey: `task-retry:${source.id}`, coalescedCount,
      payload: { issueId: f.issue.id, taskRetry: { schema: "paperclip.task-retry.v1", strategy: "evaluate",
        sourceRunId: source.id, actorId: "owner", actorSource: "session" }, ...payloadExtra },
    }).returning();
    const releaseIssueExecution = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => "owner",
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    });
    const result = await releaseIssueExecution({ companyId: f.company.id, runId: source.id, now: new Date(), suppressImmediateRecovery: true });
    const [after] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
    const started = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake.id));
    return { result, after, started };
  }

  /** The Retry is kept: it becomes a run of its own and is never marked coalesced on the source run. */
  function expectStarts(r: Awaited<ReturnType<typeof release>>, source: { id: string }) {
    expect(r.after.status).not.toBe("coalesced");
    expect(r.after.runId).not.toBe(source.id);
    expect(r.result.outcome.kind).toBe("promoted");
    expect(r.started).toHaveLength(1);
  }

  it("starts when the source run answered both of its messages", async () => {
    const f = await fixture();
    const a = await f.person("first message", f.next()), d = await f.person("second message", f.next());
    const retryAt = f.next();
    const source = await f.run("succeeded", { finishedAt: f.next(), wake: [a.id, d.id] });
    const ra = await f.reply(source.id, "answer to the first", f.next()), rd = await f.reply(source.id, "answer to the second", f.next());
    await db.update(heartbeatRuns).set({ resultJson: { continuousReplies: {
      a: { commentId: ra.id, questionCommentIds: [a.id] }, d: { commentId: rd.id, questionCommentIds: [d.id] } } } })
      .where(eq(heartbeatRuns.id, source.id));
    expectStarts(await release(f, source, retryAt), source);
  });

  it("starts when the source run succeeded without publishing any answer", async () => {
    const f = await fixture();
    const a = await f.person("first message", f.next());
    const retryAt = f.next();
    const source = await f.run("succeeded", { finishedAt: f.next(), wake: [a.id] });
    expectStarts(await release(f, source, retryAt), source);
  });

  // Review path 1: an earlier turn receives D and a steered B but saves ONE final that answers only B. Counted per message,
  // that one reply stands for both D and B. Then A's run reads D through task history and answers only D, and A looks
  // answered because A's run received it and a later reply exists. A was never answered.
  it("starts when one earlier final was counted for two messages and the resumed run answered only a message it read", async () => {
    const f = await fixture();
    const d = await f.person("D", f.next()), b = await f.person("B", f.next());
    const earlier = await f.run("succeeded", { finishedAt: f.next(), wake: [d.id], steered: [b.id] });
    await f.reply(earlier.id, "answer to B only", f.next());
    const a = await f.person("A", f.next());
    const retryAt = f.next();
    const source = await f.run("succeeded", { finishedAt: f.next(), wake: [a.id] });
    await f.reply(source.id, "answer to D only", f.next());
    expectStarts(await release(f, source, retryAt), source);
  });

  // Review path 2: an older message D is still owed, then 49 answered exchanges, then A. D lies beyond any bounded look at
  // the newest messages, yet the resumed run can read it through task history and answer only D.
  it("starts when an older unanswered message lies beyond the newest 50", async () => {
    const f = await fixture();
    await f.person("D, older and still owed", f.next());
    for (let i = 0; i < 49; i++) {
      const m = await f.person(`exchange ${i}`, f.next());
      const r = await f.run("succeeded", { finishedAt: f.next(), wake: [m.id] });
      await f.reply(r.id, `answer ${i}`, f.next());
    }
    const a = await f.person("A", f.next());
    const retryAt = f.next();
    const source = await f.run("succeeded", { finishedAt: f.next(), wake: [a.id] });
    await f.reply(source.id, "answer to D only", f.next());
    expectStarts(await release(f, source, retryAt), source);
  });

  it("starts a Retry pressed on a run that had already finished", async () => {
    const f = await fixture();
    const a = await f.person("first message", f.next());
    const source = await f.run("succeeded", { finishedAt: f.next(), wake: [a.id] });
    await f.reply(source.id, "answer", f.next());
    expectStarts(await release(f, source, f.next()), source);
  });

  it("never folds a Retry into a source run that stayed failed", async () => {
    const f = await fixture();
    const a = await f.person("first message", f.next());
    const retryAt = f.next();
    const source = await f.run("failed", { finishedAt: f.next(), wake: [a.id] });
    const r = await release(f, source, retryAt);
    expect(r.after.status).not.toBe("coalesced");
    expect(r.after.runId).not.toBe(source.id);
  });

  // A parked Retry can also carry other input (a merged message, an approval, a coalesced signal): it always starts.
  it.each([
    ["a merged message", { payloadExtra: { queuedCommentIds: ["00000000-0000-4000-8000-000000000001"] }, coalescedCount: 0 }],
    ["a merged wake context", { payloadExtra: { _paperclipWakeContext: { wakeReason: "approval_approved",
      wakeCommentIds: ["00000000-0000-4000-8000-000000000002"] } }, coalescedCount: 0 }],
    ["an approval", { payloadExtra: { approvalId: "00000000-0000-4000-8000-000000000003" }, coalescedCount: 0 }],
    ["a coalesced signal", { payloadExtra: {}, coalescedCount: 1 }],
  ])("never drops a parked Retry that also carries %s", async (_label, extra) => {
    const f = await fixture();
    const a = await f.person("first message", f.next());
    const retryAt = f.next();
    const source = await f.run("succeeded", { finishedAt: f.next(), wake: [a.id] });
    await f.reply(source.id, "answer", f.next());
    const r = await release(f, source, retryAt, extra.payloadExtra, extra.coalescedCount);
    expect(r.after.status).not.toBe("coalesced");
    expect(r.after.runId).not.toBe(source.id);
  });
});
