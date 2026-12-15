import { agentWakeupRequests, agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createReleaseIssueExecution } from "../application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "./postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// #23397 R50 (r50-G1 on f0d8280e): A's run failed its start, persisted a same-run
// resume and read `failed`; the owner's Retry of it was accepted and parked
// behind that run. The run then resumed and answered. Releasing it promoted the
// parked Retry into a second run, which answered again.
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

  async function parkedRetry(input: { sourceStatus: "succeeded" | "failed"; retryAt: Date; finishedAt: Date;
    payloadExtra?: Record<string, unknown>; coalescedCount?: number }) {
    const [company] = await db.insert(companies).values({ name: "R50 fixture", issuePrefix: `R${Math.floor(Math.random() * 1e6)}`,
      defaultResponsibleUserId: "owner" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "R50 agent", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "R50 chat", status: "in_progress",
      priority: "medium", assigneeAgentId: agent.id }).returning();
    const [source] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id,
      invocationSource: "on_demand", status: input.sourceStatus, finishedAt: input.finishedAt,
      contextSnapshot: { issueId: issue.id } }).returning();
    await db.update(issues).set({ executionRunId: source.id }).where(eq(issues.id, issue.id));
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

  it("folds the Retry into its source run when that run answered after the Retry was pressed", async () => {
    const pressed = new Date(Date.now() - 120_000);
    const { result, after, started, source } = await parkedRetry({ sourceStatus: "succeeded", retryAt: pressed,
      finishedAt: new Date(pressed.getTime() + 105_000) });
    expect(started).toEqual([]);
    expect(result.outcome.kind).not.toBe("promoted");
    expect(after).toMatchObject({ status: "coalesced", runId: source.id });
  });

  // A parked Retry can also carry other input (a merged message, an approval, a
  // coalesced signal). The run that answered never read it, so it must not fold.
  it.each([
    ["a merged message", { payloadExtra: { queuedCommentIds: ["00000000-0000-4000-8000-000000000001"] } }],
    ["a merged wake context", { payloadExtra: { _paperclipWakeContext: { wakeReason: "approval_approved",
      wakeCommentIds: ["00000000-0000-4000-8000-000000000002"] } } }],
    ["an approval", { payloadExtra: { approvalId: "00000000-0000-4000-8000-000000000003" } }],
    ["a coalesced signal", { coalescedCount: 1 }],
  ])("never folds a parked Retry that also carries %s", async (_label, extra) => {
    const pressed = new Date(Date.now() - 120_000);
    const { after, source } = await parkedRetry({ sourceStatus: "succeeded", retryAt: pressed,
      finishedAt: new Date(pressed.getTime() + 105_000), ...extra });
    expect(after.status).not.toBe("coalesced");
    expect(after.runId).not.toBe(source.id);
  });

  it("still starts a Retry pressed on a run that had already finished", async () => {
    const finished = new Date(Date.now() - 120_000);
    const { result, started } = await parkedRetry({ sourceStatus: "succeeded", retryAt: new Date(finished.getTime() + 5_000),
      finishedAt: finished });
    expect(result.outcome.kind).toBe("promoted");
    expect(started).toHaveLength(1);
  });

  it("never folds a Retry into a source run that stayed failed", async () => {
    const pressed = new Date(Date.now() - 120_000);
    const { after, source } = await parkedRetry({ sourceStatus: "failed", retryAt: pressed,
      finishedAt: new Date(pressed.getTime() + 105_000) });
    expect(after.status).not.toBe("coalesced");
    expect(after.runId).not.toBe(source.id);
  });
});
