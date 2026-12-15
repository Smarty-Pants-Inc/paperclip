import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies as callbacks } from "../../__tests__/helpers/heartbeat-queue.js";
import { withQueuedCommentIdsInRunContext } from "../issue-queued-comment-queue.js";
import { createHeartbeatQueue } from "./queue.js";

// A dispatcher can read a queued assignment run before a person discards the message riding on it. The discard
// clears the run's message ids and its stored responsible user; the claim must not dispatch with the identity it
// would resolve from its older copy. Real PostgreSQL and the real claim path.
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_QUEUE_TEST_DATABASE_URL");
const support = external ? { supported: true, reason: undefined } : await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping stale claim identity tests: ${support.reason}`);
describe.skipIf(!support.supported)("a claim made from a copy read before a discard", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (!external) database = await startEmbeddedPostgresTestDatabase("paperclip-queue-stale-claim-identity");
    db = createDb(external ?? database!.connectionString, { maxConnections: 4 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  async function queuedAssignment() {
    const [company] = await db.insert(companies).values({ name: "Stale claim", issuePrefix: "SC" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Queue agent", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {} }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Queue task", status: "todo",
      assigneeAgentId: agent.id, responsibleUserId: "queue-owner" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "assignment",
      status: "queued" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, status: "queued",
      invocationSource: "assignment", wakeupRequestId: wake.id, contextSnapshot: { issueId: issue.id, wakeReason: "issue_assigned" } })
      .returning();
    await db.update(agentWakeupRequests).set({ runId: run.id }).where(eq(agentWakeupRequests.id, wake.id));
    await db.update(issues).set({ executionRunId: run.id, executionAgentNameKey: agent.name, executionLockedAt: new Date() })
      .where(eq(issues.id, issue.id));
    return { company, agent, issue, run };
  }

  it("dispatches as the task's responsible user, not as the author of the discarded message", async () => {
    const f = await queuedAssignment();
    const [comment] = await db.insert(issueComments).values({ companyId: f.company.id, issueId: f.issue.id,
      authorType: "user", authorUserId: "queue-member", body: "Discarded note" }).returning();
    // The dispatcher's copy: the member's message rides on the run, and the run stores the member.
    const [staleCopy] = await db.update(heartbeatRuns).set({ responsibleUserId: "queue-member",
      contextSnapshot: withQueuedCommentIdsInRunContext({ issueId: f.issue.id, wakeReason: "issue_assigned" }, [comment.id]) })
      .where(eq(heartbeatRuns.id, f.run.id)).returning();
    // The discard lands before the claim locks the run.
    await db.update(heartbeatRuns).set({ responsibleUserId: null,
      contextSnapshot: { issueId: f.issue.id, wakeReason: "issue_assigned" } }).where(eq(heartbeatRuns.id, f.run.id));
    await db.delete(issueComments).where(eq(issueComments.id, comment.id));
    const deps = callbacks(db);
    deps.getAgent.mockResolvedValue(f.agent);
    expect(await createHeartbeatQueue(db, deps).claimQueuedRun(staleCopy))
      .toMatchObject({ id: f.run.id, status: "running", responsibleUserId: "queue-owner" });
  });

  it("still dispatches an untouched queued assignment with its stored user", async () => {
    const f = await queuedAssignment();
    const [queued] = await db.update(heartbeatRuns).set({ responsibleUserId: "queue-owner" })
      .where(eq(heartbeatRuns.id, f.run.id)).returning();
    const deps = callbacks(db);
    deps.getAgent.mockResolvedValue(f.agent);
    expect(await createHeartbeatQueue(db, deps).claimQueuedRun(queued))
      .toMatchObject({ id: f.run.id, status: "running", responsibleUserId: "queue-owner" });
  });
});
