import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { and, eq, inArray } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { watchSecondConnections } from "./helpers/second-connections.fork.js";
import { heartbeatService } from "../services/heartbeat.js";

// Fork: a run that ends releases its task in one transaction. If that transaction reads something on a second connection
// of the same pool, as many runs ending at once as the pool has connections wait for each other for good.
const support = await getEmbeddedPostgresTestSupport();
const POOL = 3;

describe.skipIf(!support.supported)("runs that end at the same time", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let outside: ReturnType<typeof createDb>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-runs-ending-");
    outside = createDb(database.connectionString, { maxConnections: 2 });
    db = createDb(database.connectionString, { maxConnections: POOL, applicationName: "ending-runs" });
  }, 90_000);
  afterEach(async () => {
    // Let a server that stands still go, so that the next case starts clean.
    await outside.execute(sql`select pg_terminate_backend(pid) from pg_stat_activity
      where application_name = 'ending-runs' and state = 'idle in transaction'`);
  });
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await outside?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  /** A task whose run is at work, with a wake that waits for its end. */
  async function taskWithWaitingWake() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID();
    const issuePrefix = `T${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;
    await outside.insert(companies).values({ id: companyId, name: "Made up", issuePrefix, requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: "made-up-person" });
    await outside.insert(agents).values({ id: agentId, companyId, name: "Made up", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await outside.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", triggerDetail: "system",
      status: "running", runtimeMode: "legacy", startedAt: new Date(), contextSnapshot: { issueId } });
    await outside.insert(issues).values({ id: issueId, companyId, title: "Made up", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, issueNumber: 1, identifier: `${issuePrefix}-1`, executionRunId: runId });
    await outside.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "process", taskKey: issueId, sessionDisplayId: `session of ${issueId}` });
    await outside.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "system", requestedByActorId: "test", payload: { issueId } });
    return { companyId, issueId, runId, wakeId };
  }

  // The promoted run stays queued: a server in a worktree starts none.
  const service = () => heartbeatService(db, { runtimeEnv: { PAPERCLIP_IN_WORKTREE: "true" } });
  const end = (runId: string) => service().cancelRun(runId, undefined, { errorCode: "workspace_busy",
    resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false } } });
  const connections = async (condition: ReturnType<typeof sql>) => Number((await outside.execute<{ n: number }>(sql`
    select count(*)::int as n from pg_stat_activity where application_name = 'ending-runs' and ${condition}`))[0]!.n);

  it("releases every task when as many runs end at once as the pool has connections", async () => {
    const tasks: Awaited<ReturnType<typeof taskWithWaitingWake>>[] = [];
    for (let index = 0; index < POOL; index++) tasks.push(await taskWithWaitingWake());
    // Hold the tasks until each ending run has its transaction open, on every connection of the pool.
    let letGo!: () => void;
    const until = new Promise<void>(resolve => { letGo = resolve; });
    let held!: () => void;
    const taken = new Promise<void>(resolve => { held = resolve; });
    const holding = outside.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(inArray(issues.id, tasks.map(task => task.issueId))).for("update");
      held();
      await until;
    });
    await taken;
    const ending = Promise.all(tasks.map(task => end(task.runId)));
    let ended = false;
    ending.then(() => { ended = true; }, () => { ended = true; });
    await expect.poll(() => connections(sql`wait_event_type = 'Lock'`), { timeout: 30_000 }).toBe(POOL);
    letGo();
    await holding;
    try { await expect.poll(() => ended, { timeout: 20_000 }).toBe(true); }
    catch { throw new Error(`The server stands still: ${await connections(sql`state = 'idle in transaction'`)} of ${POOL} connections wait inside a transaction`); }
    await ending;
    for (const task of tasks) {
      const [wake] = await outside.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, task.wakeId));
      const [next] = await outside.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.status, "queued")));
      expect(next).toMatchObject({ id: wake!.runId, sessionIdBefore: `session of ${task.issueId}`, responsibleUserId: "made-up-person" });
    }
  }, 90_000);

  it("takes no second connection inside the release", async () => {
    const task = await taskWithWaitingWake();
    const watch = watchSecondConnections();
    try { await end(task.runId); } finally { watch.stop(); }
    expect(watch.seen).toEqual([]);
  });
});
